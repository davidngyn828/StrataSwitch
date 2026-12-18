import { and, asc, eq, sql } from 'drizzle-orm';
import type { MessageProducer, OutgoingMessage } from './broker.js';
import type { AnyPgDb } from './outbox.js';
import { outboxEvents, type OutboxEvent } from '../db/schema.js';

export interface OutboxRelayOptions {
  batchSize?: number;
  pollIntervalMs?: number;
  /** After this many failed publishes a row is parked as FAILED so it can't block the queue. */
  maxAttempts?: number;
  baseBackoffMs?: number;
  maxBackoffMs?: number;
  /** Advisory lock id: only one relay instance publishes at a time, preserving order. */
  lockId?: number;
  now?: () => Date;
  onError?: (err: unknown) => void;
}

export interface TickResult {
  published: number;
  failed: number;
  /** Another relay instance holds the lock. */
  skipped: boolean;
}

export class OutboxRelay {
  private readonly o: Required<Omit<OutboxRelayOptions, 'onError'>> & Pick<OutboxRelayOptions, 'onError'>;
  private timer?: NodeJS.Timeout;
  private running = false;
  private inFlight: Promise<unknown> = Promise.resolve();

  constructor(private readonly db: AnyPgDb, private readonly producer: MessageProducer, opts: OutboxRelayOptions = {}) {
    this.o = {
      batchSize: 100,
      pollIntervalMs: 200,
      maxAttempts: 20,
      baseBackoffMs: 500,
      maxBackoffMs: 30_000,
      lockId: 0x5374_7261, // "Stra"
      now: () => new Date(),
      onError: undefined,
      ...opts,
    };
  }

  private backoff(attempts: number): number {
    return Math.min(this.o.maxBackoffMs, this.o.baseBackoffMs * 2 ** Math.max(0, attempts - 1));
  }

  /**
   * One relay pass inside a single DB transaction:
   *   lock → read oldest due rows → publish → mark published, all or nothing.
   * A crash between publish and commit re-publishes the batch (at-least-once), so consumers must
   * dedupe on `event_id` (sent as a header).
   */
  async tick(): Promise<TickResult> {
    return this.db.transaction(async (tx) => {
      const lock = await tx.execute(sql`select pg_try_advisory_xact_lock(${this.o.lockId}) as locked`);
      const locked = (lock.rows as Array<{ locked: boolean }>)[0]?.locked;
      if (!locked) return { published: 0, failed: 0, skipped: true };

      const now = this.o.now();
      const pending = await tx
        .select()
        .from(outboxEvents)
        .where(eq(outboxEvents.status, 'PENDING'))
        .orderBy(asc(outboxEvents.id))
        .limit(this.o.batchSize)
        .for('update', { skipLocked: true });

      // Per-key head-of-line blocking: a message that is backing off holds back every later message
      // with the same topic+key, otherwise a retry would publish out of order.
      const blocked = new Set<string>();
      const rows = pending.filter((r) => {
        const k = `${r.topic}|${r.partitionKey}`;
        if (blocked.has(k)) return false;
        if (r.nextAttemptAt > now) {
          blocked.add(k);
          return false;
        }
        return true;
      });
      if (!rows.length) return { published: 0, failed: 0, skipped: false };

      const toMessage = (r: OutboxEvent): OutgoingMessage => ({
        key: r.partitionKey,
        value: JSON.stringify(r.payload),
        headers: { ...(r.headers as Record<string, string>), event_id: r.eventId },
      });

      // Fast path: whole batch, preserving id order within each topic.
      const byTopic = new Map<string, OutboxEvent[]>();
      for (const r of rows) byTopic.set(r.topic, [...(byTopic.get(r.topic) ?? []), r]);

      let publishedIds: number[] = [];
      let failed = 0;
      try {
        for (const [topic, group] of byTopic) await this.producer.send(topic, group.map(toMessage));
        publishedIds = rows.map((r) => r.id);
      } catch {
        // Slow path: one by one in id order; stop at the first failure so later rows of the
        // same key are never published ahead of it.
        for (const r of rows) {
          try {
            await this.producer.send(r.topic, [toMessage(r)]);
            publishedIds.push(r.id);
          } catch (err) {
            const attempts = r.attempts + 1;
            const dead = attempts >= this.o.maxAttempts;
            await tx
              .update(outboxEvents)
              .set({
                attempts,
                lastError: err instanceof Error ? err.message : String(err),
                status: dead ? 'FAILED' : 'PENDING',
                nextAttemptAt: new Date(now.getTime() + this.backoff(attempts)),
              })
              .where(eq(outboxEvents.id, r.id));
            failed = 1;
            this.o.onError?.(err);
            break;
          }
        }
      }

      for (const id of publishedIds) {
        await tx.update(outboxEvents).set({ status: 'PUBLISHED', publishedAt: now }).where(eq(outboxEvents.id, id));
      }
      return { published: publishedIds.length, failed, skipped: false };
    });
  }

  /** Drain everything currently due (test/shutdown helper). */
  async flush(maxTicks = 50): Promise<number> {
    let total = 0;
    for (let i = 0; i < maxTicks; i++) {
      const r = await this.tick();
      total += r.published;
      if (r.published === 0) break;
    }
    return total;
  }

  start(): void {
    if (this.running) return;
    this.running = true;
    const loop = async () => {
      if (!this.running) return;
      this.inFlight = this.tick().catch((err) => this.o.onError?.(err));
      await this.inFlight;
      if (this.running) this.timer = setTimeout(loop, this.o.pollIntervalMs);
    };
    this.timer = setTimeout(loop, 0);
  }

  async stop(): Promise<void> {
    this.running = false;
    if (this.timer) clearTimeout(this.timer);
    await this.inFlight;
  }
}

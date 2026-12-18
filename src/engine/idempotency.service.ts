import { createHash } from 'node:crypto';
import { and, eq, isNull, lt, lte, or } from 'drizzle-orm';
import type { PgDatabase } from 'drizzle-orm/pg-core';
import type { Redis } from 'ioredis';
import { idempotencyKeys } from '../db/schema.js';

// Works with node-postgres (prod) and PGlite (tests).
// eslint-disable-next-line @typescript-eslint/no-explicit-any
export type AnyPgDb = PgDatabase<any, any>;

/** Deterministic JSON: object keys sorted recursively so {a,b} and {b,a} hash identically. */
export function stableStringify(value: unknown): string {
  if (value === null || typeof value !== 'object') return JSON.stringify(value) ?? 'null';
  if (Array.isArray(value)) return `[${value.map(stableStringify).join(',')}]`;
  const obj = value as Record<string, unknown>;
  return `{${Object.keys(obj).filter((k) => obj[k] !== undefined).sort().map((k) => `${JSON.stringify(k)}:${stableStringify(obj[k])}`).join(',')}}`;
}

export const sha256Hex = (s: string) => createHash('sha256').update(s).digest('hex');

export type BeginResult =
  /** Caller owns the key and must `complete` or `release` it. */
  | { kind: 'NEW'; id: string }
  /** Same key + same body already finished: return the stored response (HTTP 200/original). */
  | { kind: 'REPLAY'; status: number; body: unknown; transactionId: string | null }
  /** Same key is being processed right now (HTTP 409, client may retry). */
  | { kind: 'IN_FLIGHT' }
  /** Same key, different body (HTTP 422). */
  | { kind: 'MISMATCH' };

export interface IdempotencyOptions {
  /** How long an IN_PROGRESS claim blocks others before it can be taken over (crashed worker). */
  lockMs?: number;
  /** Retention of keys. */
  ttlMs?: number;
  now?: () => Date;
}

/**
 * Idempotency for inbound API commands (`X-Idempotency-Key`), backed by `idempotency_keys`.
 * A takeover after lock expiry returns NEW again, so the work behind it must itself be safe to
 * repeat (the `transactions (domain, idempotency_key)` unique index guarantees that).
 */
export class IdempotencyService {
  private readonly lockMs: number;
  private readonly ttlMs: number;
  private readonly now: () => Date;

  constructor(private readonly db: AnyPgDb, opts: IdempotencyOptions = {}) {
    this.lockMs = opts.lockMs ?? 30_000;
    this.ttlMs = opts.ttlMs ?? 24 * 3_600_000;
    this.now = opts.now ?? (() => new Date());
  }

  hashRequest(body: unknown): string {
    return sha256Hex(stableStringify(body));
  }

  async begin(scope: string, key: string, body: unknown): Promise<BeginResult> {
    const t = idempotencyKeys;
    const requestHash = this.hashRequest(body);
    const now = this.now();
    const lockedUntil = new Date(now.getTime() + this.lockMs);

    // Expired keys are forgotten.
    await this.db.delete(t).where(and(eq(t.scope, scope), eq(t.key, key), lt(t.expiresAt, now)));

    for (let attempt = 0; attempt < 3; attempt++) {
      const inserted = await this.db
        .insert(t)
        .values({ scope, key, requestHash, status: 'IN_PROGRESS', lockedUntil, expiresAt: new Date(now.getTime() + this.ttlMs) })
        .onConflictDoNothing({ target: [t.scope, t.key] })
        .returning({ id: t.id });
      if (inserted[0]) return { kind: 'NEW', id: inserted[0].id };

      const [row] = await this.db.select().from(t).where(and(eq(t.scope, scope), eq(t.key, key)));
      if (!row) continue; // released between our insert and select: try again
      if (row.requestHash !== requestHash) return { kind: 'MISMATCH' };
      if (row.status === 'COMPLETED') {
        return { kind: 'REPLAY', status: row.responseStatus ?? 200, body: row.responseBody, transactionId: row.transactionId };
      }
      if (row.lockedUntil && row.lockedUntil > now) return { kind: 'IN_FLIGHT' };

      // Stale lock: take over atomically (only one contender's UPDATE matches).
      const taken = await this.db
        .update(t)
        .set({ lockedUntil })
        .where(and(eq(t.id, row.id), eq(t.status, 'IN_PROGRESS'), or(isNull(t.lockedUntil), lte(t.lockedUntil, now))))
        .returning({ id: t.id });
      return taken[0] ? { kind: 'NEW', id: taken[0].id } : { kind: 'IN_FLIGHT' };
    }
    return { kind: 'IN_FLIGHT' };
  }

  /** Store the response so retries replay it. Pass a transaction as `executor` to make it atomic with the work. */
  async complete(id: string, result: { status: number; body: unknown; transactionId?: string }, executor: AnyPgDb = this.db): Promise<void> {
    await executor
      .update(idempotencyKeys)
      .set({ status: 'COMPLETED', responseStatus: result.status, responseBody: result.body ?? null, transactionId: result.transactionId ?? null, lockedUntil: null })
      .where(eq(idempotencyKeys.id, id));
  }

  /** Give the key back after a failure that had no side effects, so the client can retry. */
  async release(id: string, executor: AnyPgDb = this.db): Promise<void> {
    await executor.delete(idempotencyKeys).where(and(eq(idempotencyKeys.id, id), eq(idempotencyKeys.status, 'IN_PROGRESS')));
  }
}

// Only delete the claim if it is still the short "processing" marker, never a finished "done".
const RELEASE_LUA = `if redis.call('GET', KEYS[1]) == 'processing' then return redis.call('DEL', KEYS[1]) end return 0`;

export type ClaimResult = 'NEW' | 'DUPLICATE';

export interface WebhookDeduperOptions {
  prefix?: string;
  /** How long a duplicate is remembered after success. */
  doneTtlMs?: number;
  /** Claim lifetime if the claimer dies before finishing. */
  processingTtlMs?: number;
}

/**
 * Fast-path webhook dedup in Redis (Postgres unique index on webhook_audit_logs is the durable
 * backstop). claim → work → markDone, or release on failure so the vendor's retry is accepted.
 */
export class WebhookDeduper {
  private readonly prefix: string;
  private readonly doneTtlMs: number;
  private readonly processingTtlMs: number;

  constructor(private readonly redis: Redis, opts: WebhookDeduperOptions = {}) {
    this.prefix = opts.prefix ?? 'strata:';
    this.doneTtlMs = opts.doneTtlMs ?? 7 * 24 * 3_600_000;
    this.processingTtlMs = opts.processingTtlMs ?? 60_000;
  }

  /** `evt:<vendor id>` when the vendor sends one, else a hash of the exact bytes received. */
  static dedupKey(externalEventId: string | undefined, rawBody: string): string {
    return externalEventId ? `evt:${externalEventId}` : `sha256:${sha256Hex(rawBody)}`;
  }

  private k(providerId: string, dedupKey: string) {
    return `${this.prefix}wh:{${providerId}}:${dedupKey}`;
  }

  async claim(providerId: string, dedupKey: string): Promise<ClaimResult> {
    const ok = await this.redis.set(this.k(providerId, dedupKey), 'processing', 'PX', this.processingTtlMs, 'NX');
    return ok === 'OK' ? 'NEW' : 'DUPLICATE';
  }

  async markDone(providerId: string, dedupKey: string): Promise<void> {
    await this.redis.set(this.k(providerId, dedupKey), 'done', 'PX', this.doneTtlMs);
  }

  async release(providerId: string, dedupKey: string): Promise<void> {
    await this.redis.eval(RELEASE_LUA, 1, this.k(providerId, dedupKey));
  }
}

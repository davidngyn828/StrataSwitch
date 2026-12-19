import { and, asc, eq, isNull } from 'drizzle-orm';
import { transactions, type Transaction } from '../db/schema.js';
import { enqueueOutbox } from '../messaging/outbox.js';
import { COMMAND_TOPICS, OPS_TOPICS } from '../messaging/topics.js';
import type { AttemptRecord } from './fallback.js';
import type { AnyPgDb } from './idempotency.service.js';

export const ESCALATED = 'RECONCILIATION_ESCALATED';

export interface ReconciliationConfig {
  /** First re-check this long after the transaction was parked; doubles per sweep. */
  baseDelayMs: number;
  maxDelayMs: number;
  /** Automatic re-checks before a human is called in. */
  maxSweeps: number;
  /**
   * Vendors only remember idempotency keys for a while. Past this age a replay could be treated as a
   * brand-new request (a double payment), so the system stops trying on its own.
   */
  maxAgeMs: number;
  batchSize: number;
}

export interface ReconciliationEntry {
  id: string;
  domain: string;
  entity_id: string;
  provider_id: string | null;
  sweeps: number;
  escalated: boolean;
  parked_since: Date;
  created_at: Date;
}

export type SweepResult = { requeued: string[]; escalated: string[] };

const attemptsOf = (row: Transaction) => (row.providerAttempts as AttemptRecord[]) ?? [];
const pinnedVendor = (log: AttemptRecord[]) => [...log].reverse().find((a) => a.outcome === 'IN_FLIGHT' || a.outcome === 'AMBIGUOUS')?.provider ?? null;
const autoSweeps = (log: AttemptRecord[]) => log.filter((a) => a.outcome === 'RECONCILE_RETRY' && a.kind !== 'OPERATOR').length;

/**
 * Resolves "a vendor may have acted but we never saw the answer" (NEEDS_RECONCILIATION).
 *
 * A re-check is not a new code path: the transaction goes back to QUEUED and the normal outbound worker
 * runs it again. That keeps every safety property: the command is pinned to the vendor that may have acted
 * (never a different one), it replays the same vendor-side idempotency key (so the vendor returns its existing
 * record instead of creating a second payment), and the outcome, event and breaker accounting are the usual ones.
 *
 * When automation stops being safe (too many sweeps, or older than the vendor's idempotency window) the
 * transaction is escalated: left parked, alerted on `ops.reconciliation`, and handed to operators via the
 * admin API (`retry` once more, or `writeOff` as FAILED after checking the vendor's dashboard).
 */
export class ReconciliationService {
  private readonly cfg: ReconciliationConfig;

  constructor(private readonly db: AnyPgDb, config: Partial<ReconciliationConfig> = {}, private readonly now: () => Date = () => new Date()) {
    this.cfg = { baseDelayMs: 60_000, maxDelayMs: 30 * 60_000, maxSweeps: 5, maxAgeMs: 24 * 3_600_000, batchSize: 100, ...config };
  }

  async list(opts: { limit?: number } = {}): Promise<ReconciliationEntry[]> {
    const rows = await this.db
      .select().from(transactions).where(eq(transactions.status, 'NEEDS_RECONCILIATION')).orderBy(asc(transactions.updatedAt)).limit(Math.min(opts.limit ?? 100, 500));
    return rows.map((r) => ({
      id: r.id, domain: r.domain, entity_id: r.entityId, provider_id: pinnedVendor(attemptsOf(r)), sweeps: autoSweeps(attemptsOf(r)),
      escalated: r.failureCode === ESCALATED, parked_since: r.updatedAt, created_at: r.createdAt,
    }));
  }

  /** Periodic job: re-check what is due, escalate what automation should no longer touch. Safe to run on many instances. */
  async sweep(now: Date = this.now()): Promise<SweepResult> {
    const out: SweepResult = { requeued: [], escalated: [] };
    const rows = await this.db
      .select().from(transactions)
      .where(and(eq(transactions.status, 'NEEDS_RECONCILIATION'), isNull(transactions.failureCode)))
      .orderBy(asc(transactions.updatedAt)).limit(this.cfg.batchSize);

    for (const row of rows) {
      const log = attemptsOf(row);
      const sweeps = autoSweeps(log);
      if (sweeps >= this.cfg.maxSweeps || now.getTime() - row.createdAt.getTime() > this.cfg.maxAgeMs) {
        if (await this.escalate(row, now, sweeps >= this.cfg.maxSweeps ? 'max sweeps reached' : 'older than vendor idempotency window')) out.escalated.push(row.id);
        continue;
      }
      const delay = Math.min(this.cfg.maxDelayMs, this.cfg.baseDelayMs * 2 ** sweeps);
      if (now.getTime() - row.updatedAt.getTime() < delay) continue;
      if (await this.requeue(row, { outcome: 'RECONCILE_RETRY', provider: pinnedVendor(log) ?? '*', at: now.toISOString() })) out.requeued.push(row.id);
    }
    return out;
  }

  /** Operator: one more attempt now, even if escalated or past the idempotency window (their call). */
  async retry(id: string, by = 'operator'): Promise<'REQUEUED' | 'NOT_FOUND' | 'CONFLICT'> {
    const row = await this.parked(id);
    if (!row) return 'NOT_FOUND';
    const log = attemptsOf(row);
    const ok = await this.requeue(row, { outcome: 'RECONCILE_RETRY', kind: 'OPERATOR', reason: `by ${by}`, provider: pinnedVendor(log) ?? '*', at: this.now().toISOString() }, true);
    return ok ? 'REQUEUED' : 'CONFLICT';
  }

  /**
   * Operator: after checking the vendor, declare the transaction FAILED (money did not move). The outbound worker
   * finalises it so the canonical `*.updated` FAILED event goes out like any other failure. Irreversible: do not use
   * if there is any chance the vendor executed it.
   */
  async writeOff(id: string, by: string, reason: string): Promise<'WRITTEN_OFF' | 'NOT_FOUND' | 'CONFLICT'> {
    const row = await this.parked(id);
    if (!row) return 'NOT_FOUND';
    const log = attemptsOf(row);
    const ok = await this.requeue(row, { outcome: 'WRITE_OFF', provider: pinnedVendor(log) ?? '*', reason: `${by}: ${reason}`, at: this.now().toISOString() }, true);
    return ok ? 'WRITTEN_OFF' : 'CONFLICT';
  }

  private async parked(id: string): Promise<Transaction | undefined> {
    const [row] = await this.db.select().from(transactions).where(and(eq(transactions.id, id), eq(transactions.status, 'NEEDS_RECONCILIATION')));
    return row;
  }

  /** Guarded on status + version: concurrent sweepers / operators cannot both re-queue the same transaction. */
  private requeue(row: Transaction, marker: AttemptRecord, clearEscalation = false): Promise<boolean> {
    return this.db.transaction(async (tx) => {
      const updated = await tx
        .update(transactions)
        .set({ status: 'QUEUED', providerAttempts: [...attemptsOf(row), marker], version: row.version + 1, ...(clearEscalation ? { failureCode: null } : {}) })
        .where(and(eq(transactions.id, row.id), eq(transactions.status, 'NEEDS_RECONCILIATION'), eq(transactions.version, row.version)))
        .returning({ id: transactions.id });
      if (!updated[0]) return false;
      await enqueueOutbox(tx, {
        aggregateType: `transaction.${row.domain.toLowerCase()}`, aggregateId: row.id,
        topic: row.domain === 'PAYMENT' ? COMMAND_TOPICS.payments : COMMAND_TOPICS.kyc,
        partitionKey: row.entityId, payload: { transaction_id: row.id, domain: row.domain }, headers: { domain: row.domain, reconcile: marker.outcome },
      });
      return true;
    });
  }

  private escalate(row: Transaction, now: Date, why: string): Promise<boolean> {
    return this.db.transaction(async (tx) => {
      const updated = await tx
        .update(transactions)
        .set({ failureCode: ESCALATED, version: row.version + 1 })
        .where(and(eq(transactions.id, row.id), eq(transactions.status, 'NEEDS_RECONCILIATION'), isNull(transactions.failureCode), eq(transactions.version, row.version)))
        .returning({ id: transactions.id });
      if (!updated[0]) return false;
      await enqueueOutbox(tx, {
        aggregateType: `transaction.${row.domain.toLowerCase()}`, aggregateId: row.id, topic: OPS_TOPICS.reconciliation, partitionKey: row.id,
        payload: {
          event_id: crypto.randomUUID(), event_type: 'reconciliation.escalated', transaction_id: row.id, domain: row.domain, entity_id: row.entityId,
          provider_id: pinnedVendor(attemptsOf(row)), reason: why, occurred_at: now.toISOString(),
        },
        headers: { event_type: 'reconciliation.escalated' },
      });
      return true;
    });
  }
}

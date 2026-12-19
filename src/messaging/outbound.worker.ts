import { randomUUID } from 'node:crypto';
import { and, eq } from 'drizzle-orm';
import { z } from 'zod';
import { limitFromCapabilities } from '../engine/rate-limiter.js';
import type { ProviderRegistry } from '../adapters/registry.js';
import type { KycUpdate, PaymentUpdate } from '../adapters/interfaces.js';
import {
  InitiateVerificationRequestSchema, KycUpdatedEventSchema, PaymentSubmittedEventSchema, PaymentUpdatedEventSchema,
  PaymentTransferRequestSchema, SCHEMA_VERSION, topicForEvent,
  type IdentityVerification, type InitiateVerificationRequest, type PaymentFailureCode, type PaymentTransfer, type PaymentTransferRequest,
} from '../canonical/index.js';
import { transactions, type Transaction } from '../db/schema.js';
import type { CircuitBreaker } from '../engine/circuit-breaker.js';
import { executeChain, type AttemptRecord, type ChainResult } from '../engine/fallback.js';
import type { AnyPgDb } from '../engine/idempotency.service.js';
import type { TokenBucketRateLimiter } from '../engine/rate-limiter.js';
import { KYC_TXN_STATUS, PAYMENT_TXN_STATUS } from '../engine/status-maps.js';
import { kycCircuitKey, NoRouteError, paymentCircuitKey, type RouteDecision, type RouterService } from '../engine/router.service.js';
import type { BrokerMessage } from './broker.js';
import { enqueueOutbox } from './outbox.js';
import { COMMAND_TOPICS, OPS_TOPICS } from './topics.js';

/** Origin of events StrataSwitch itself generates (no vendor involved). */
export const SYSTEM_PROVIDER_ID = 'strataswitch';

/**
 * What a handled command did. `RETRY` means a delayed copy of the command was scheduled through the outbox; the handler
 * returns immediately (offset committed) instead of sleeping or throwing, so one struggling vendor never stalls a partition.
 */
export type OutboundOutcome = 'DONE' | 'RETRY' | 'IGNORED';

export interface OutboundWorkerConfig {
  /** Failed delivery rounds (all-candidates-failed, or ambiguous) before giving up. */
  maxRounds: number;
  retryBaseMs: number;
  retryMaxMs: number;
  maxRateWaitMs: number;
}

export interface OutboundWorkerDeps {
  db: AnyPgDb;
  registry: ProviderRegistry;
  router: RouterService;
  breaker: CircuitBreaker;
  limiter: TokenBucketRateLimiter;
  config?: Partial<OutboundWorkerConfig>;
  now?: () => Date;
  log?: (msg: string, ctx?: Record<string, unknown>) => void;
}

const CommandSchema = z.object({ transaction_id: z.string().uuid(), domain: z.enum(['PAYMENT', 'KYC']) });

type Terminal =
  | { kind: 'SUCCESS'; providerId: string; update: PaymentUpdate | KycUpdate }
  | { kind: 'FAIL'; code: string; paymentCode?: PaymentFailureCode; message?: string; kycRejectReasons?: IdentityVerification['rejection_reasons'] }
  | { kind: 'RECONCILE' };

interface DomainOps<Req> {
  parse(row: Transaction): Req;
  route(req: Req): Promise<RouteDecision>;
  call(providerId: string, req: Req, row: Transaction): Promise<PaymentUpdate | KycUpdate>;
  circuitKey(providerId: string, req: Req): string;
  rateLimit(providerId: string): ReturnType<typeof limitFromCapabilities>;
  /** Money moves only to the vendor that may already have acted; KYC is retry-safe. */
  pinToUnresolvedVendor: boolean;
  noRoute(): Terminal;
  rejected(): Terminal;
  exhausted(pinned: boolean): Terminal;
  finalize(row: Transaction, req: Req, log: AttemptRecord[], terminal: Terminal): Promise<void>;
}

/**
 * Flow 1, steps 3–5. Consumes commands, routes, rate-limits, calls the adapter through the circuit
 * breaker, falls back only when that cannot cause a duplicate, then persists the outcome and stages
 * the canonical event in the outbox atomically.
 *
 * Crash safety: an `IN_FLIGHT` attempt is persisted BEFORE every vendor call. If we die after the
 * vendor accepted but before we recorded it, the redelivered command finds that marker and is
 * pinned to the same vendor (which dedups on the idempotency key). It never fails over.
 */
export class OutboundWorker {
  private readonly cfg: OutboundWorkerConfig;
  private readonly now: () => Date;

  constructor(private readonly d: OutboundWorkerDeps) {
    this.cfg = { maxRounds: 5, retryBaseMs: 200, retryMaxMs: 5_000, maxRateWaitMs: 250, ...d.config };
    this.now = d.now ?? (() => new Date());
  }

  /** Broker handler. Always resolves on a handled message (commit offset); a throw is only for unexpected faults. */
  async handle(msg: BrokerMessage): Promise<OutboundOutcome> {
    const parsed = CommandSchema.safeParse(safeJson(msg.value));
    if (!parsed.success) {
      this.d.log?.('dropping malformed command', { offset: msg.offset });
      return 'IGNORED'; // poison message: retrying can't help
    }
    const { transaction_id, domain } = parsed.data;
    const [row] = await this.d.db.select().from(transactions).where(eq(transactions.id, transaction_id));
    if (!row) {
      this.d.log?.('command for unknown transaction', { transaction_id });
      return 'IGNORED';
    }
    if (row.status !== 'QUEUED') return 'IGNORED'; // already handled: redelivery / duplicate publish

    return domain === 'PAYMENT' ? this.drive(row, this.paymentOps()) : this.drive(row, this.kycOps());
  }

  // ---------------------------------------------------------------- generic driver

  private async drive<Req>(row: Transaction, ops: DomainOps<Req>): Promise<'DONE' | 'RETRY'> {
    const fin = async (...a: Parameters<DomainOps<Req>['finalize']>) => {
      await ops.finalize(...a);
      return 'DONE' as const;
    };
    const req = ops.parse(row);
    const log: AttemptRecord[] = [...((row.providerAttempts as AttemptRecord[]) ?? [])];
    // Rounds count from the last reconciler re-queue: each reconciliation sweep gets a fresh retry budget.
    const failedRounds = () => {
      const since = log.findLastIndex((a) => a.outcome === 'RECONCILE_RETRY' || a.outcome === 'WRITE_OFF');
      return log.slice(since + 1).filter((a) => a.outcome === 'ROUND_FAILED' || a.outcome === 'AMBIGUOUS').length;
    };
    const writeOff = log.findLast((a) => a.outcome === 'WRITE_OFF');
    if (writeOff) return fin(row, req, log, { kind: 'FAIL', code: 'RECONCILIATION_WRITE_OFF', paymentCode: 'PROVIDER_ERROR', message: writeOff.reason ?? 'written off by operator' });
    const unresolved = ops.pinToUnresolvedVendor ? [...log].reverse().find((a) => a.outcome === 'IN_FLIGHT' || a.outcome === 'AMBIGUOUS')?.provider : undefined;

    if (failedRounds() >= this.cfg.maxRounds) return fin(row, req, log, unresolved ? { kind: 'RECONCILE' } : ops.exhausted(false));

    let candidates: string[];
    if (unresolved) {
      candidates = [unresolved];
    } else {
      try {
        candidates = (await ops.route(req)).candidates.map((c) => c.providerId);
      } catch (err) {
        if (!(err instanceof NoRouteError)) throw err;
        if (!err.transient) return fin(row, req, log, ops.noRoute());
        // Everything capable is behind an open circuit: an outage, not an unsupported request.
        log.push({ provider: '*', outcome: 'ROUND_FAILED', kind: 'ALL_CIRCUITS_OPEN', at: this.now().toISOString() });
        await this.d.db.update(transactions).set({ providerAttempts: log }).where(eq(transactions.id, row.id));
        if (failedRounds() >= this.cfg.maxRounds) return fin(row, req, log, ops.exhausted(false));
        return this.retryLater(row, failedRounds(), 'all capable providers are circuit-open');
      }
    }

    const persist = () => this.d.db.update(transactions).set({ providerAttempts: log }).where(eq(transactions.id, row.id));
    const result: ChainResult<PaymentUpdate | KycUpdate> = await executeChain({
      candidates,
      circuitKey: (p) => ops.circuitKey(p, req),
      rateLimit: (p) => ops.rateLimit(p),
      call: (p) => ops.call(p, req, row),
      breaker: this.d.breaker,
      limiter: this.d.limiter,
      maxRateWaitMs: this.cfg.maxRateWaitMs,
      now: this.now,
      beforeCall: async (p) => {
        log.push({ provider: p, outcome: 'IN_FLIGHT', at: this.now().toISOString() });
        await persist(); // durable BEFORE the vendor is contacted
      },
      afterCall: async (p, record) => {
        const i = log.findLastIndex((a) => a.provider === p && a.outcome === 'IN_FLIGHT');
        if (i >= 0) log[i] = record;
        else log.push(record);
        await persist();
      },
    });

    switch (result.kind) {
      case 'OK':
        return fin(row, req, log, { kind: 'SUCCESS', providerId: result.providerId, update: result.result });
      case 'REJECTED':
        return fin(row, req, log, ops.rejected());
      case 'AMBIGUOUS':
        if (failedRounds() >= this.cfg.maxRounds) return fin(row, req, log, { kind: 'RECONCILE' });
        return this.retryLater(row, failedRounds(), `ambiguous outcome from ${result.providerId}: ${result.error.kind}`);
      case 'EXHAUSTED':
        log.push({ provider: '*', outcome: 'ROUND_FAILED', at: this.now().toISOString() });
        await persist();
        if (failedRounds() >= this.cfg.maxRounds) return fin(row, req, log, unresolved ? { kind: 'RECONCILE' } : ops.exhausted(false));
        return this.retryLater(row, failedRounds(), unresolved ? `pinned vendor ${unresolved} unavailable` : 'all providers failed');
    }
  }

  /**
   * Schedule the next attempt through the outbox (exponential backoff) and return, rather than sleeping inside the
   * handler. The delayed copy is a normal command: if this process dies before the offset is committed the original is
   * redelivered too, and the status guard + the round budget in `providerAttempts` keep the extra copy harmless.
   */
  private async retryLater(row: Transaction, rounds: number, why: string): Promise<'RETRY'> {
    const delayMs = Math.min(this.cfg.retryMaxMs, this.cfg.retryBaseMs * 2 ** Math.max(0, rounds - 1));
    this.d.log?.('retry scheduled', { transaction: row.id, in_ms: delayMs, why });
    await this.d.db.transaction((tx) =>
      enqueueOutbox(tx, {
        aggregateType: `transaction.${row.domain.toLowerCase()}`, aggregateId: row.id,
        topic: row.domain === 'PAYMENT' ? COMMAND_TOPICS.payments : COMMAND_TOPICS.kyc,
        partitionKey: row.entityId, payload: { transaction_id: row.id, domain: row.domain },
        headers: { domain: row.domain, retry: String(rounds) }, availableAt: new Date(this.now().getTime() + delayMs),
      }),
    );
    return 'RETRY';
  }

  // ---------------------------------------------------------------- shared persistence

  /** Atomically: guard on QUEUED, write the outcome, stage the canonical event. */
  private async commit(
    row: Transaction,
    patch: Partial<typeof transactions.$inferInsert>,
    event?: { topic: string; key: string; payload: unknown; type: string },
  ): Promise<void> {
    await this.d.db.transaction(async (tx) => {
      const updated = await tx
        .update(transactions)
        .set({ ...patch, version: row.version + 1 })
        .where(and(eq(transactions.id, row.id), eq(transactions.status, 'QUEUED')))
        .returning({ id: transactions.id });
      if (!updated[0]) return; // someone else already progressed it (duplicate worker): do nothing
      if (event) {
        await enqueueOutbox(tx, {
          aggregateType: `transaction.${row.domain.toLowerCase()}`, aggregateId: row.id,
          topic: event.topic, partitionKey: event.key, payload: event.payload, headers: { event_type: event.type },
        });
      }
    });
  }

  /** Ops alert: a vendor may have acted but we could not confirm it. Not part of Core's canonical stream. */
  private reconciliationEvent(row: Transaction, log: AttemptRecord[]) {
    if (log.some((a) => a.outcome === 'RECONCILE_RETRY')) return undefined; // alert once; later re-parks are the reconciler's business
    const vendor = [...log].reverse().find((a) => a.outcome === 'IN_FLIGHT' || a.outcome === 'AMBIGUOUS')?.provider ?? null;
    const payload = {
      event_id: randomUUID(), event_type: 'reconciliation.required', transaction_id: row.id, domain: row.domain,
      entity_id: row.entityId, provider_id: vendor, occurred_at: this.now().toISOString(),
    };
    return { topic: OPS_TOPICS.reconciliation, key: row.id, payload, type: 'reconciliation.required' };
  }

  // ---------------------------------------------------------------- payments

  private paymentOps(): DomainOps<PaymentTransferRequest> {
    const { registry, router } = this.d;
    const transferOf = (row: Transaction, req: PaymentTransferRequest, p: Partial<PaymentTransfer>): PaymentTransfer => ({
      transfer_id: row.id, idempotency_key: req.idempotency_key, rail: req.rail, amount_minor_units: req.amount_minor_units,
      currency: req.currency, source_account: req.source_account, destination_account: req.destination_account,
      status: 'QUEUED', created_at: row.createdAt.toISOString(), updated_at: this.now().toISOString(), ...p,
    });
    const eventOf = (t: PaymentTransfer, providerId: string) => {
      const type = t.status === 'SUBMITTED' ? 'payment.submitted' : 'payment.updated';
      const schema = type === 'payment.submitted' ? PaymentSubmittedEventSchema : PaymentUpdatedEventSchema;
      const ev = schema.parse({
        event_id: randomUUID(), schema_version: SCHEMA_VERSION, event_type: type, entity_id: t.transfer_id,
        provider_id: providerId, occurred_at: t.updated_at, received_at: t.updated_at, payload: t,
      });
      return { topic: topicForEvent(type), key: ev.entity_id, payload: ev, type };
    };
    const fail = (code: PaymentFailureCode, message?: string): Terminal => ({ kind: 'FAIL', code, paymentCode: code, message });

    return {
      parse: (row) => PaymentTransferRequestSchema.parse(row.request),
      route: (req) => router.routePayment(req),
      call: (p, req, row) => registry.getPayment(p).initiateTransfer(req, { transferId: row.id }),
      circuitKey: (p, req) => paymentCircuitKey(p, req.rail),
      rateLimit: (p) => limitFromCapabilities(registry.getPayment(p).capabilities),
      pinToUnresolvedVendor: true,
      noRoute: () => fail('UNSUPPORTED_CORRIDOR', 'no provider can service this transfer'),
      rejected: () => fail('PROVIDER_ERROR', 'provider rejected the request'),
      exhausted: () => fail('RAIL_UNAVAILABLE', 'all providers unavailable'),
      finalize: async (row, req, log, t) => {
        if (t.kind === 'RECONCILE') {
          this.d.log?.('payment needs reconciliation', { transaction: row.id });
          return this.commit(row, { status: 'NEEDS_RECONCILIATION', providerAttempts: log }, this.reconciliationEvent(row, log));
        }
        if (t.kind === 'SUCCESS') {
          const u = t.update as PaymentUpdate;
          const state = transferOf(row, req, {
            status: u.status, provider_used: t.providerId, provider_reference: u.providerReference,
            ...(u.status === 'FAILED' ? { failure_code: u.failureCode ?? 'UNKNOWN', failure_message: u.failureMessage } : {}),
          });
          return this.commit(
            row,
            { status: PAYMENT_TXN_STATUS[u.status], state, providerUsed: t.providerId, providerReference: u.providerReference, failureCode: state.failure_code ?? null, providerAttempts: log },
            eventOf(state, t.providerId),
          );
        }
        const state = transferOf(row, req, { status: 'FAILED', failure_code: t.paymentCode ?? 'UNKNOWN', failure_message: t.message });
        return this.commit(row, { status: 'FAILED', state, failureCode: t.code, providerAttempts: log }, eventOf(state, SYSTEM_PROVIDER_ID));
      },
    };
  }

  // ---------------------------------------------------------------- KYC

  private kycOps(): DomainOps<InitiateVerificationRequest> {
    const { registry, router } = this.d;
    const verificationOf = (row: Transaction, req: InitiateVerificationRequest, p: Partial<IdentityVerification>): IdentityVerification => ({
      verification_id: row.id, external_user_id: req.applicant.external_user_id, subject_type: req.applicant.subject_type,
      status: 'PENDING', provider_id: SYSTEM_PROVIDER_ID, provider_reference: 'none', documents: [], rejection_reasons: [], required_actions: [],
      created_at: row.createdAt.toISOString(), updated_at: this.now().toISOString(), ...p,
    });
    const eventOf = (v: IdentityVerification) => {
      const ev = KycUpdatedEventSchema.parse({
        event_id: randomUUID(), schema_version: SCHEMA_VERSION, event_type: 'kyc.updated', entity_id: v.external_user_id,
        provider_id: v.provider_id, occurred_at: v.updated_at, received_at: v.updated_at, payload: v,
      });
      return { topic: topicForEvent('kyc.updated'), key: ev.entity_id, payload: ev, type: 'kyc.updated' };
    };

    return {
      parse: (row) => InitiateVerificationRequestSchema.parse(row.request),
      route: (req) => router.routeKyc(req),
      call: (p, req) => registry.getKyc(p).initiateVerification(req),
      circuitKey: (p) => kycCircuitKey(p),
      rateLimit: (p) => limitFromCapabilities(registry.getKyc(p).capabilities),
      pinToUnresolvedVendor: false, // vendor-side idempotent: failing over is harmless
      // "No provider covers this country" is a decision (REJECTED); other failures are FAILED (could not be performed).
      noRoute: () => ({ kind: 'FAIL', code: 'NO_ROUTE', kycRejectReasons: ['UNSUPPORTED_COUNTRY'] }),
      rejected: () => ({ kind: 'FAIL', code: 'PROVIDER_REJECTED' }),
      exhausted: () => ({ kind: 'FAIL', code: 'ALL_PROVIDERS_UNAVAILABLE' }),
      finalize: async (row, req, log, t) => {
        if (t.kind === 'RECONCILE') return this.commit(row, { status: 'NEEDS_RECONCILIATION', providerAttempts: log }, this.reconciliationEvent(row, log));
        if (t.kind === 'SUCCESS') {
          const u = t.update as KycUpdate;
          const state = verificationOf(row, req, {
            status: u.status, provider_id: t.providerId, provider_reference: u.providerReference,
            rejection_reasons: u.rejectionReasons, required_actions: u.requiredActions,
          });
          return this.commit(
            row,
            { status: KYC_TXN_STATUS[u.status], state, providerUsed: t.providerId, providerReference: u.providerReference, providerAttempts: log },
            eventOf(state),
          );
        }
        if (t.kycRejectReasons) {
          const state = verificationOf(row, req, { status: 'REJECTED', rejection_reasons: t.kycRejectReasons });
          return this.commit(row, { status: 'FAILED', state, failureCode: t.code, providerAttempts: log }, eventOf(state));
        }
        const state = verificationOf(row, req, { status: 'FAILED', failure_code: t.code === 'PROVIDER_REJECTED' ? 'REQUEST_REJECTED' : 'PROVIDER_UNAVAILABLE' });
        return this.commit(row, { status: 'FAILED', state, failureCode: t.code, providerAttempts: log }, eventOf(state));
      },
    };
  }
}

function safeJson(s: string): unknown {
  try {
    return JSON.parse(s);
  } catch {
    return undefined;
  }
}

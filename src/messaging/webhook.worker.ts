import { randomUUID } from 'node:crypto';
import { and, eq } from 'drizzle-orm';
import { ZodError } from 'zod';
import { WebhookParseError } from '../adapters/errors.js';
import type { IKycProvider, IPaymentRailProvider, RawWebhook } from '../adapters/interfaces.js';
import type { ProviderRegistry } from '../adapters/registry.js';
import {
  IdentityVerificationSchema, PaymentTransferSchema, RawWebhookMessageSchema, WEBHOOK_DLQ_TOPIC, topicForEvent,
  type CanonicalEvent,
} from '../canonical/index.js';
import { transactions, webhookAuditLogs, type Transaction, type WebhookAuditLog } from '../db/schema.js';
import type { AnyPgDb } from '../engine/idempotency.service.js';
import { KYC_TXN_STATUS, PAYMENT_TXN_STATUS } from '../engine/status-maps.js';
import { decideKyc, decidePayment, isStale, type Decision } from '../engine/transitions.js';
import type { BrokerMessage } from './broker.js';
import { enqueueOutbox } from './outbox.js';

/** Expected to resolve by itself (record not committed yet, concurrent writer): retry, don't dead-letter yet. */
class TransientError extends Error {}
/** Will never succeed no matter how often retried: dead-letter immediately. */
class PermanentError extends Error {}

export interface WebhookWorkerConfig {
  /** Transient failures tolerated before dead-lettering. */
  maxAttempts: number;
  retryBaseMs: number;
  retryMaxMs: number;
}

export interface WebhookWorkerDeps {
  db: AnyPgDb;
  registry: ProviderRegistry;
  config?: Partial<WebhookWorkerConfig>;
  now?: () => Date;
  log?: (msg: string, ctx?: Record<string, unknown>) => void;
}

export type WebhookOutcome = 'APPLIED' | 'IGNORED' | 'DLQ' | 'SKIPPED' | 'RETRY';

/**
 * Flow 2, steps 3–4: raw vendor webhook → canonical event.
 * Consumes `webhooks.raw.<provider>` (partitioned by the vendor's entity reference, so one
 * entity's events arrive in order), but still defends against reordering via the transition rules
 * and vendor timestamps, because vendors retry late and replays re-inject old events.
 */
export class WebhookWorker {
  private readonly cfg: WebhookWorkerConfig;
  private readonly now: () => Date;

  constructor(private readonly d: WebhookWorkerDeps) {
    this.cfg = { maxAttempts: 5, retryBaseMs: 100, retryMaxMs: 5_000, ...d.config };
    this.now = d.now ?? (() => new Date());
  }

  /** Broker handler. Always resolves for a handled message; transient failures schedule a delayed copy (`RETRY`) instead of sleeping. */
  async handle(msg: BrokerMessage): Promise<WebhookOutcome> {
    let parsed;
    try {
      parsed = RawWebhookMessageSchema.parse(JSON.parse(msg.value));
    } catch {
      // No audit id to hang a DLQ row on: forward the bytes untouched so nothing is silently lost.
      await this.d.db.transaction((tx) =>
        enqueueOutbox(tx, { aggregateType: 'webhook', aggregateId: 'unknown', topic: WEBHOOK_DLQ_TOPIC, partitionKey: msg.key ?? 'unknown', payload: { stage: 'worker', reason: 'malformed raw message', original: msg.value } }),
      );
      return 'DLQ';
    }

    const [audit] = await this.d.db.select().from(webhookAuditLogs).where(eq(webhookAuditLogs.id, parsed.audit_log_id));
    if (!audit) {
      this.d.log?.('raw webhook without audit row', { id: parsed.audit_log_id });
      return 'SKIPPED';
    }
    if (audit.status === 'NORMALIZED' || audit.status === 'DLQ' || audit.status === 'REJECTED') return 'SKIPPED'; // redelivery of a finished one

    try {
      return await this.process(audit, { body: parsed.body, headers: parsed.headers });
    } catch (err) {
      if (err instanceof WebhookParseError || err instanceof PermanentError || err instanceof ZodError) {
        await this.deadLetter(audit, err.message);
        return 'DLQ';
      }
      // Anything else (incl. DB hiccups) is treated as transient.
      const attempts = audit.attempts + 1;
      const reason = err instanceof Error ? err.message : String(err);
      if (attempts >= this.cfg.maxAttempts) {
        await this.deadLetter({ ...audit, attempts }, `gave up after ${attempts} attempts: ${reason}`);
        return 'DLQ';
      }
      // Count the attempt and schedule the next one atomically. The delayed copy keeps the same key, so it also holds
      // back later webhooks for the same vendor reference (order preserved) without stalling any other partition key.
      const delayMs = Math.min(this.cfg.retryMaxMs, this.cfg.retryBaseMs * 2 ** (attempts - 1));
      const { event_id: _drop, ...headers } = msg.headers ?? {};
      await this.d.db.transaction(async (tx) => {
        await tx.update(webhookAuditLogs).set({ attempts, error: reason }).where(eq(webhookAuditLogs.id, audit.id));
        await enqueueOutbox(tx, {
          aggregateType: 'webhook', aggregateId: audit.id, topic: msg.topic, partitionKey: msg.key ?? audit.providerId,
          payload: parsed, headers: { ...headers, retry: String(attempts) }, availableAt: new Date(Date.now() + delayMs),
        });
      });
      return 'RETRY';
    }
  }

  private async process(audit: WebhookAuditLog, raw: RawWebhook): Promise<WebhookOutcome> {
    const provider = this.d.registry.get(audit.providerId);
    if (!provider) throw new PermanentError(`unknown provider ${audit.providerId}`);
    const meta = provider.extractWebhookMeta(raw);

    const [row] = await this.d.db
      .select()
      .from(transactions)
      .where(and(eq(transactions.providerUsed, audit.providerId), eq(transactions.providerReference, meta.providerReference)));
    // The vendor can call back before our own commit of providerReference lands.
    if (!row) throw new TransientError(`no transaction for ${audit.providerId}/${meta.providerReference} yet`);

    const event = this.normalize(provider, row, raw);
    const decision = this.decide(row, event);
    if (!decision.apply) {
      await this.markAudit(audit.id, row.id, `ignored: ${decision.reason}`);
      return 'IGNORED';
    }

    const status = event.event_type === 'kyc.updated' ? KYC_TXN_STATUS[event.payload.status] : PAYMENT_TXN_STATUS[event.payload.status];
    const failureCode = event.event_type === 'kyc.updated' ? null : (event.payload.failure_code ?? null);
    const applied = await this.d.db.transaction(async (tx) => {
      // Optimistic lock: a concurrent writer (another webhook, the outbound worker) bumps `version`.
      const updated = await tx
        .update(transactions)
        .set({ status, state: event.payload, failureCode, lastEventAt: new Date(event.occurred_at), version: row.version + 1 })
        .where(and(eq(transactions.id, row.id), eq(transactions.version, row.version)))
        .returning({ id: transactions.id });
      if (!updated[0]) return false;
      await enqueueOutbox(tx, {
        aggregateType: `transaction.${row.domain.toLowerCase()}`, aggregateId: row.id,
        topic: topicForEvent(event.event_type), partitionKey: event.entity_id, payload: event, headers: { event_type: event.event_type },
      });
      await tx.update(webhookAuditLogs).set({ status: 'NORMALIZED', processedAt: this.now(), transactionId: row.id, error: null }).where(eq(webhookAuditLogs.id, audit.id));
      return true;
    });
    if (!applied) throw new TransientError('concurrent update, retrying');
    return 'APPLIED';
  }

  private normalize(provider: IKycProvider | IPaymentRailProvider, row: Transaction, raw: RawWebhook): CanonicalEvent {
    const base = { eventId: randomUUID(), receivedAt: this.now().toISOString() };
    if (provider.kind === 'KYC') {
      if (row.domain !== 'KYC') throw new PermanentError(`KYC provider ${provider.id} referenced a ${row.domain} transaction`);
      return provider.toCanonicalEvent(raw, { ...base, verification: IdentityVerificationSchema.parse(row.state) });
    }
    if (row.domain !== 'PAYMENT') throw new PermanentError(`payment provider ${provider.id} referenced a ${row.domain} transaction`);
    return provider.toCanonicalEvent(raw, { ...base, transfer: PaymentTransferSchema.parse(row.state) });
  }

  private decide(row: Transaction, event: CanonicalEvent): Decision {
    if (isStale(event.occurred_at, row.lastEventAt)) return { apply: false, reason: `stale (occurred ${event.occurred_at}, already applied ${row.lastEventAt!.toISOString()})` };
    if (event.event_type === 'kyc.updated') return decideKyc(IdentityVerificationSchema.parse(row.state).status, event.payload.status);
    return decidePayment(PaymentTransferSchema.parse(row.state).status, event.payload.status);
  }

  private async markAudit(id: string, transactionId: string, note: string) {
    await this.d.db.update(webhookAuditLogs).set({ status: 'NORMALIZED', processedAt: this.now(), transactionId, error: note }).where(eq(webhookAuditLogs.id, id));
  }

  private async deadLetter(audit: WebhookAuditLog, reason: string) {
    await this.d.db.transaction(async (tx) => {
      await tx.update(webhookAuditLogs).set({ status: 'DLQ', error: reason, attempts: audit.attempts, processedAt: this.now() }).where(eq(webhookAuditLogs.id, audit.id));
      await enqueueOutbox(tx, {
        aggregateType: 'webhook', aggregateId: audit.id, topic: WEBHOOK_DLQ_TOPIC, partitionKey: audit.providerId,
        payload: { audit_log_id: audit.id, provider_id: audit.providerId, reason, attempts: audit.attempts, stage: 'worker' },
      });
    });
    this.d.log?.('webhook dead-lettered', { id: audit.id, reason });
  }
}

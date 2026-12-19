import { createHash, randomUUID } from 'node:crypto';
import { and, eq, sql } from 'drizzle-orm';
import type { ProviderRegistry } from '../adapters/registry.js';
import { WebhookParseError } from '../adapters/errors.js';
import { rawWebhookTopic, WEBHOOK_DLQ_TOPIC, type RawWebhookMessage } from '../canonical/index.js';
import { webhookAuditLogs } from '../db/schema.js';
import { enqueueOutbox } from '../messaging/outbox.js';
import { WebhookDeduper, type AnyPgDb } from './idempotency.service.js';

export interface GatewayResponse {
  status: 200 | 202 | 401 | 404 | 500;
  body: { status: 'accepted' | 'duplicate' | 'dlq' | 'rejected' | 'unknown_provider' | 'error'; audit_log_id?: string };
}

export interface WebhookGatewayDeps {
  db: AnyPgDb;
  registry: ProviderRegistry;
  deduper: WebhookDeduper;
  now?: () => Date;
  log?: (msg: string, ctx?: Record<string, unknown>) => void;
}

/** Never persist credentials a vendor (or attacker) put in headers. */
const REDACTED = new Set(['authorization', 'cookie', 'proxy-authorization', 'x-api-key', 'x-app-token']);
const MAX_REJECTED_BODY = 64 * 1024;

export function sanitizeHeaders(h: Record<string, unknown>): Record<string, string> {
  const out: Record<string, string> = {};
  for (const [k, v] of Object.entries(h)) {
    if (typeof v === 'string' && !REDACTED.has(k.toLowerCase())) out[k.toLowerCase()] = v;
  }
  return out;
}

const sha256 = (s: string) => createHash('sha256').update(s).digest('hex');

/**
 * Inbound webhook gateway (Flow 2, steps 1–2). Does the minimum before answering the vendor:
 *   verify signature → dedup (Redis fast path, Postgres unique index as backstop) → archive the raw
 *   payload + stage `webhooks.raw.<provider>` in the outbox (one transaction) → 202.
 * Normalisation happens asynchronously in `WebhookWorker`.
 */
export class WebhookGateway {
  private readonly now: () => Date;

  constructor(private readonly d: WebhookGatewayDeps) {
    this.now = d.now ?? (() => new Date());
  }

  async ingest(providerId: string, body: string, rawHeaders: Record<string, unknown>): Promise<GatewayResponse> {
    const provider = this.d.registry.get(providerId);
    if (!provider) return { status: 404, body: { status: 'unknown_provider' } };

    const headers = sanitizeHeaders(rawHeaders);
    const raw = { body, headers: Object.fromEntries(Object.entries(rawHeaders).filter(([, v]) => typeof v === 'string').map(([k, v]) => [k.toLowerCase(), v as string])) };

    // 1. Authenticity. Forged requests are archived (for forensics) but never claim a dedup slot.
    if (!provider.verifyWebhook(raw)) {
      await this.archiveRejected(providerId, body, headers).catch((err) => this.d.log?.('failed to archive rejected webhook', { err: String(err) }));
      return { status: 401, body: { status: 'rejected' } };
    }

    // 2. Identify the event. A signed but unparseable payload is ours to dead-letter, not the vendor's to retry.
    let meta;
    try {
      meta = provider.extractWebhookMeta(raw);
    } catch (err) {
      if (!(err instanceof WebhookParseError)) throw err;
      return this.deadLetterAtGate(providerId, body, headers, err.message);
    }

    // 3. Dedup. Redis outage must not stop ingestion: the DB unique index still guarantees once-only.
    const dedupKey = WebhookDeduper.dedupKey(meta.externalEventId, body);
    let claimed = true;
    try {
      claimed = (await this.d.deduper.claim(providerId, dedupKey)) === 'NEW';
    } catch (err) {
      this.d.log?.('dedup cache unavailable, relying on database', { err: String(err) });
    }
    if (!claimed) {
      await this.bumpDuplicate(providerId, dedupKey);
      return { status: 200, body: { status: 'duplicate' } };
    }

    // 4. Archive + stage, atomically.
    let auditId: string | null;
    try {
      auditId = await this.d.db.transaction(async (tx) => {
        const id = randomUUID();
        const inserted = await tx
          .insert(webhookAuditLogs)
          .values({ id, providerId, dedupKey, externalEventId: meta.externalEventId, payloadHash: sha256(body), headers, rawBody: body, signatureValid: true, status: 'RECEIVED', receivedAt: this.now() })
          .onConflictDoNothing()
          .returning({ id: webhookAuditLogs.id });
        if (!inserted[0]) return null; // DB says we've seen it (Redis had forgotten)
        const message: RawWebhookMessage = { audit_log_id: id, provider_id: providerId, external_event_id: meta.externalEventId, received_at: this.now().toISOString(), headers, body };
        await enqueueOutbox(tx, { aggregateType: 'webhook', aggregateId: id, topic: rawWebhookTopic(providerId), partitionKey: meta.providerReference, payload: message });
        return id;
      });
    } catch (err) {
      await this.d.deduper.release(providerId, dedupKey).catch(() => {}); // let the vendor's retry through
      this.d.log?.('webhook ingestion failed', { providerId, err: String(err) });
      return { status: 500, body: { status: 'error' } };
    }

    if (!auditId) {
      await this.d.deduper.markDone(providerId, dedupKey).catch(() => {});
      await this.bumpDuplicate(providerId, dedupKey);
      return { status: 200, body: { status: 'duplicate' } };
    }
    await this.d.deduper.markDone(providerId, dedupKey).catch(() => {});
    return { status: 202, body: { status: 'accepted', audit_log_id: auditId } };
  }

  private async bumpDuplicate(providerId: string, dedupKey: string): Promise<void> {
    await this.d.db
      .update(webhookAuditLogs)
      .set({ duplicateCount: sql`${webhookAuditLogs.duplicateCount} + 1` })
      .where(and(eq(webhookAuditLogs.providerId, providerId), eq(webhookAuditLogs.dedupKey, dedupKey), eq(webhookAuditLogs.signatureValid, true)))
      .catch(() => {}); // bookkeeping only
  }

  private async archiveRejected(providerId: string, body: string, headers: Record<string, string>): Promise<void> {
    await this.d.db.insert(webhookAuditLogs).values({
      providerId, dedupKey: `rejected:${randomUUID()}`, payloadHash: sha256(body), headers,
      rawBody: body.slice(0, MAX_REJECTED_BODY), signatureValid: false, status: 'REJECTED', error: 'invalid signature', receivedAt: this.now(),
    });
  }

  private async deadLetterAtGate(providerId: string, body: string, headers: Record<string, string>, reason: string): Promise<GatewayResponse> {
    try {
      const id = randomUUID();
      const stored = await this.d.db.transaction(async (tx) => {
        const inserted = await tx
          .insert(webhookAuditLogs)
          .values({ id, providerId, dedupKey: `unparseable:${sha256(body)}`, payloadHash: sha256(body), headers, rawBody: body, signatureValid: true, status: 'DLQ', error: reason, receivedAt: this.now() })
          .onConflictDoNothing()
          .returning({ id: webhookAuditLogs.id });
        if (!inserted[0]) return false; // same garbage re-sent: already dead-lettered, don't queue it twice
        await enqueueOutbox(tx, { aggregateType: 'webhook', aggregateId: id, topic: WEBHOOK_DLQ_TOPIC, partitionKey: providerId, payload: { audit_log_id: id, provider_id: providerId, reason, stage: 'gateway' } });
        return true;
      });
      if (!stored) return { status: 200, body: { status: 'duplicate' } };
      return { status: 202, body: { status: 'dlq', audit_log_id: id } }; // ack so the vendor stops retrying a payload we can't parse
    } catch (err) {
      this.d.log?.('failed to dead-letter webhook', { err: String(err) });
      return { status: 500, body: { status: 'error' } };
    }
  }
}

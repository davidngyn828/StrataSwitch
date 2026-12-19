import { and, desc, eq, inArray } from 'drizzle-orm';
import { rawWebhookTopic, type RawWebhookMessage } from '../canonical/index.js';
import { webhookAuditLogs, type WebhookAuditLog } from '../db/schema.js';
import { enqueueOutbox } from '../messaging/outbox.js';
import type { AnyPgDb } from './idempotency.service.js';

export interface DlqEntry {
  id: string;
  provider_id: string;
  external_event_id: string | null;
  error: string | null;
  attempts: number;
  received_at: Date;
  processed_at: Date | null;
}

const toEntry = (r: WebhookAuditLog): DlqEntry => ({
  id: r.id, provider_id: r.providerId, external_event_id: r.externalEventId, error: r.error,
  attempts: r.attempts, received_at: r.receivedAt, processed_at: r.processedAt,
});

/** Operator tooling for dead-lettered webhooks. */
export class DlqService {
  constructor(private readonly db: AnyPgDb) {}

  async list(opts: { provider?: string; limit?: number } = {}): Promise<DlqEntry[]> {
    const rows = await this.db
      .select()
      .from(webhookAuditLogs)
      .where(opts.provider ? and(eq(webhookAuditLogs.status, 'DLQ'), eq(webhookAuditLogs.providerId, opts.provider)) : eq(webhookAuditLogs.status, 'DLQ'))
      .orderBy(desc(webhookAuditLogs.receivedAt))
      .limit(Math.min(opts.limit ?? 50, 500));
    return rows.map(toEntry);
  }

  /**
   * Re-inject dead-lettered webhooks into `webhooks.raw.<provider>` exactly as originally received.
   * Safe to repeat: normalisation ignores stale/no-op events, so replaying can't regress a transaction.
   * Only DLQ rows are replayable (rejected/forged ones never are).
   */
  async replay(opts: { ids?: string[]; provider?: string; limit?: number }): Promise<{ replayed: string[]; skipped: string[] }> {
    return this.db.transaction(async (tx) => {
      const where = opts.ids?.length
        ? inArray(webhookAuditLogs.id, opts.ids)
        : opts.provider
          ? and(eq(webhookAuditLogs.status, 'DLQ'), eq(webhookAuditLogs.providerId, opts.provider))
          : eq(webhookAuditLogs.status, 'DLQ');
      const rows = await tx.select().from(webhookAuditLogs).where(where).limit(Math.min(opts.limit ?? 100, 500)).for('update');

      const replayed: string[] = [];
      for (const r of rows) {
        if (r.status !== 'DLQ' || !r.signatureValid) continue;
        await tx.update(webhookAuditLogs).set({ status: 'RECEIVED', attempts: 0, error: null, processedAt: null }).where(eq(webhookAuditLogs.id, r.id));
        const message: RawWebhookMessage = {
          audit_log_id: r.id, provider_id: r.providerId, external_event_id: r.externalEventId ?? undefined,
          received_at: r.receivedAt.toISOString(), headers: r.headers as Record<string, string>, body: r.rawBody,
        };
        await enqueueOutbox(tx, { aggregateType: 'webhook', aggregateId: r.id, topic: rawWebhookTopic(r.providerId), partitionKey: r.providerId, payload: message, headers: { replay: 'true' } });
        replayed.push(r.id);
      }
      const skipped = (opts.ids ?? []).filter((id) => !replayed.includes(id));
      return { replayed, skipped };
    });
  }
}

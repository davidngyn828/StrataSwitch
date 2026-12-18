import { randomUUID } from 'node:crypto';
import { hmacSha256Hex } from '../../adapters/signing.js';
import { deliverWebhook } from '../webhook-sender.js';
import type { MockVendor } from './types.js';

interface Transfer {
  id: string;
  status: string;
  reason_code: string | null;
  created_at: string;
}

interface CreateBody {
  amount?: { value?: string; currency?: string };
}

export function createSepaMock(secret: string): MockVendor {
  const transfers = new Map<string, Transfer>();
  const byIdempotencyKey = new Map<string, string>();
  let created = 0;

  return {
    id: 'sepa-rail-a',
    createdCount: () => created,
    reset() {
      transfers.clear();
      byIdempotencyKey.clear();
      created = 0;
    },
    register(app) {
      app.post<{ Body: CreateBody }>('/sepa-rail-a/v1/instant-credit-transfers', async (req, reply) => {
        const key = req.headers['idempotency-key'];
        if (typeof key !== 'string' || !key) return reply.code(400).send({ error: 'idempotency-key header required' });
        if (req.body?.amount?.currency !== 'EUR') return reply.code(422).send({ error: 'UNSUPPORTED_CURRENCY' });
        if (!/^\d+\.\d{2}$/.test(req.body.amount.value ?? '')) return reply.code(422).send({ error: 'INVALID_AMOUNT' });

        const existing = byIdempotencyKey.get(key);
        if (existing) return reply.code(200).send(transfers.get(existing));

        const t: Transfer = { id: `sct_${randomUUID().slice(0, 12)}`, status: 'PDNG', reason_code: null, created_at: new Date().toISOString() };
        transfers.set(t.id, t);
        byIdempotencyKey.set(key, t.id);
        created++;
        return reply.code(201).send(t);
      });

      app.get<{ Params: { id: string } }>('/sepa-rail-a/v1/instant-credit-transfers/:id', async (req, reply) => {
        return transfers.get(req.params.id) ?? reply.code(404).send({ error: 'NOT_FOUND' });
      });
    },
    async emitWebhook(o) {
      const t = transfers.get(o.reference);
      if (!t) throw new Error(`sepa mock: unknown transfer ${o.reference}`);
      Object.assign(t, o.state ?? {});
      const body = JSON.stringify({
        event_id: o.eventId ?? randomUUID(),
        type: 'payment.status',
        occurred_at: o.occurredAt ?? new Date().toISOString(),
        data: { id: t.id, status: t.status, reason_code: t.reason_code },
      });
      return deliverWebhook({ url: o.callbackUrl, body, copies: o.copies, headers: { 'x-sepa-signature': hmacSha256Hex(secret, body) } });
    },
  };
}

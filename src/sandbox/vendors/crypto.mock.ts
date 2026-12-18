import { randomUUID, sign, type KeyObject } from 'node:crypto';
import { deliverWebhook } from '../webhook-sender.js';
import type { MockVendor } from './types.js';

interface Transfer {
  id: string;
  client_ref: string;
  state: string;
  failure_code: string | null;
  created_at: string;
}

export function createCryptoMock(privateKey: KeyObject, now: () => number = Date.now): MockVendor {
  const transfers = new Map<string, Transfer>();
  const byClientRef = new Map<string, string>();
  let created = 0;

  return {
    id: 'crypto-usdc',
    createdCount: () => created,
    reset() {
      transfers.clear();
      byClientRef.clear();
      created = 0;
    },
    register(app) {
      app.post<{ Body: { client_ref?: string; asset?: string; amount_atomic?: string } }>('/crypto-usdc/v1/transfers', async (req, reply) => {
        const b = req.body;
        if (!b?.client_ref) return reply.code(400).send({ error: 'client_ref required' });
        if (b.asset !== 'USDC' || !/^\d+$/.test(b.amount_atomic ?? '')) return reply.code(422).send({ error: 'invalid asset or amount' });

        const existing = byClientRef.get(b.client_ref);
        if (existing) return reply.code(200).send(transfers.get(existing));

        const t: Transfer = { id: `tx_${randomUUID().slice(0, 12)}`, client_ref: b.client_ref, state: 'broadcast', failure_code: null, created_at: new Date().toISOString() };
        transfers.set(t.id, t);
        byClientRef.set(b.client_ref, t.id);
        created++;
        return reply.code(201).send(t);
      });

      app.get<{ Params: { id: string } }>('/crypto-usdc/v1/transfers/:id', async (req, reply) => {
        return transfers.get(req.params.id) ?? reply.code(404).send({ error: 'not_found' });
      });
    },
    async emitWebhook(o) {
      const t = transfers.get(o.reference);
      if (!t) throw new Error(`crypto mock: unknown transfer ${o.reference}`);
      Object.assign(t, o.state ?? {});
      const body = JSON.stringify({
        id: o.eventId ?? randomUUID(),
        transfer_id: t.id,
        state: t.state,
        failure_code: t.failure_code,
        occurred_at: o.occurredAt ?? new Date().toISOString(),
      });
      const ts = String(now());
      const signature = sign(null, Buffer.from(`${ts}.${body}`), privateKey).toString('base64');
      return deliverWebhook({ url: o.callbackUrl, body, copies: o.copies, headers: { 'x-signature-timestamp': ts, 'x-signature-ed25519': signature } });
    },
  };
}

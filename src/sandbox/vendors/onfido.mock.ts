import { randomUUID } from 'node:crypto';
import { hmacSha256Hex } from '../../adapters/signing.js';
import { deliverWebhook } from '../webhook-sender.js';
import type { MockVendor } from './types.js';

interface Check {
  id: string;
  applicant_id: string;
  status: string;
  result: string | null;
  created_at: string;
}

export function createOnfidoMock(secret: string): MockVendor {
  const applicants = new Set<string>();
  const checks = new Map<string, Check>();
  let created = 0;

  return {
    id: 'onfido',
    createdCount: () => created,
    reset() {
      applicants.clear();
      checks.clear();
      created = 0;
    },
    register(app) {
      app.post('/onfido/v3.6/applicants', async (_req, reply) => {
        const id = randomUUID();
        applicants.add(id);
        return reply.code(201).send({ id, created_at: new Date().toISOString() });
      });

      app.post<{ Body: { applicant_id?: string } }>('/onfido/v3.6/checks', async (req, reply) => {
        const applicantId = req.body?.applicant_id;
        if (!applicantId || !applicants.has(applicantId)) return reply.code(422).send({ error: { type: 'validation_error', message: 'unknown applicant' } });
        const c: Check = { id: randomUUID(), applicant_id: applicantId, status: 'in_progress', result: null, created_at: new Date().toISOString() };
        checks.set(c.id, c);
        created++;
        return reply.code(201).send(c);
      });

      app.get<{ Params: { id: string } }>('/onfido/v3.6/checks/:id', async (req, reply) => {
        const c = checks.get(req.params.id);
        return c ?? reply.code(404).send({ error: { type: 'not_found' } });
      });
    },
    async emitWebhook(o) {
      const c = checks.get(o.reference);
      if (!c) throw new Error(`onfido mock: unknown check ${o.reference}`);
      Object.assign(c, o.state ?? {});
      // Real Onfido omits `result` from the webhook and expects a follow-up GET; included here so
      // adapters can normalise synchronously. Like Onfido, there is no event id.
      const body = JSON.stringify({
        payload: {
          resource_type: 'check',
          action: c.status === 'complete' ? 'check.completed' : 'check.started',
          object: { id: c.id, status: c.status, result: c.result, completed_at_iso8601: o.occurredAt ?? new Date().toISOString() },
        },
      });
      return deliverWebhook({ url: o.callbackUrl, body, copies: o.copies, headers: { 'x-sha2-signature': hmacSha256Hex(secret, body) } });
    },
  };
}

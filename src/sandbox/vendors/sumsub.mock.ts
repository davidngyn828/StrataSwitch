import { createHash, randomUUID } from 'node:crypto';
import { hmacSha256Hex } from '../../adapters/signing.js';
import { deliverWebhook } from '../webhook-sender.js';
import type { MockVendor } from './types.js';

interface Applicant {
  id: string;
  externalUserId: string;
  levelName: string;
  createdAt: string;
  reviewStatus: string;
  reviewResult?: unknown;
}

export function createSumsubMock(secret: string): MockVendor {
  const applicants = new Map<string, Applicant>();
  const byKey = new Map<string, string>();
  let created = 0;

  return {
    id: 'sumsub',
    createdCount: () => created,
    reset() {
      applicants.clear();
      byKey.clear();
      created = 0;
    },
    register(app) {
      app.post<{ Querystring: { levelName?: string }; Body: { externalUserId?: string } }>('/sumsub/resources/applicants', async (req, reply) => {
        const externalUserId = req.body?.externalUserId;
        if (!externalUserId) return reply.code(400).send({ description: 'externalUserId required' });
        const levelName = req.query.levelName ?? 'basic';
        const key = `${externalUserId}:${levelName}`;
        const existing = byKey.get(key);
        if (existing) {
          const a = applicants.get(existing)!;
          return reply.code(200).send({ id: a.id, createdAt: a.createdAt, review: { reviewStatus: a.reviewStatus } });
        }
        const a: Applicant = { id: `sbx_${randomUUID().slice(0, 12)}`, externalUserId, levelName, createdAt: new Date().toISOString(), reviewStatus: 'init' };
        applicants.set(a.id, a);
        byKey.set(key, a.id);
        created++;
        return reply.code(201).send({ id: a.id, createdAt: a.createdAt, review: { reviewStatus: a.reviewStatus } });
      });

      app.get<{ Params: { id: string } }>('/sumsub/resources/applicants/:id/status', async (req, reply) => {
        const a = applicants.get(req.params.id);
        if (!a) return reply.code(404).send({ description: 'applicant not found' });
        return { reviewStatus: a.reviewStatus, reviewResult: a.reviewResult };
      });
    },
    async emitWebhook(o) {
      const a = applicants.get(o.reference);
      if (!a) throw new Error(`sumsub mock: unknown applicant ${o.reference}`);
      Object.assign(a, o.state ?? {});
      const body = JSON.stringify({
        type: 'applicantReviewed',
        applicantId: a.id,
        externalUserId: a.externalUserId,
        correlationId: o.eventId ?? createHash('sha1').update(randomUUID()).digest('hex'),
        createdAtMs: Date.parse(o.occurredAt ?? new Date().toISOString()),
        reviewStatus: a.reviewStatus,
        reviewResult: a.reviewResult,
      });
      return deliverWebhook({ url: o.callbackUrl, body, copies: o.copies, headers: { 'x-payload-digest': hmacSha256Hex(secret, body), 'x-payload-digest-alg': 'HMAC_SHA256_HEX' } });
    },
  };
}

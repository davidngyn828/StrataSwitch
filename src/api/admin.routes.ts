import { timingSafeEqual } from 'node:crypto';
import type { FastifyInstance, FastifyReply, FastifyRequest } from 'fastify';
import { z } from 'zod';
import type { DlqService } from '../engine/dlq.service.js';

export interface AdminDeps {
  /** Shared secret for the `x-admin-key` header. */
  apiKey: string;
  dlq: DlqService;
}

const ReplaySchema = z
  .object({
    ids: z.array(z.string().uuid()).min(1).max(500).optional(),
    provider: z.string().min(1).optional(),
    limit: z.number().int().min(1).max(500).optional(),
  })
  .strict()
  .refine((b) => b.ids || b.provider || b.limit, 'give ids, provider or limit so a replay is never accidentally unbounded');

const safeEqual = (a: string, b: string) => {
  const ba = Buffer.from(a);
  const bb = Buffer.from(b);
  return ba.length === bb.length && timingSafeEqual(ba, bb);
};

/** Operator endpoints. Everything here sits behind `x-admin-key`. */
export function adminRoutes(deps: AdminDeps) {
  return async (app: FastifyInstance) => {
    app.addHook('onRequest', async (req: FastifyRequest, reply: FastifyReply) => {
      const key = req.headers['x-admin-key'];
      if (typeof key !== 'string' || !safeEqual(key, deps.apiKey)) return reply.code(401).send({ error: 'unauthorized' });
    });

    app.get<{ Querystring: { provider?: string; limit?: string } }>('/admin/dlq', async (req) => ({
      entries: await deps.dlq.list({ provider: req.query.provider, limit: req.query.limit ? Number(req.query.limit) : undefined }),
    }));

    app.post('/admin/dlq/replay', async (req, reply) => {
      const body = ReplaySchema.safeParse(req.body ?? {});
      if (!body.success) return reply.code(400).send({ error: 'invalid_request', issues: body.error.issues.map((i) => i.message) });
      return deps.dlq.replay(body.data);
    });
  };
}

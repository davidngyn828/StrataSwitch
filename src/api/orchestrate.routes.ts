import { eq } from 'drizzle-orm';
import type { FastifyInstance } from 'fastify';
import { transactions } from '../db/schema.js';
import type { CommandIntake, IntakeResponse } from '../engine/command-intake.js';
import type { AnyPgDb } from '../engine/idempotency.service.js';

export interface OrchestrateDeps {
  intake: CommandIntake;
  db: AnyPgDb;
}

/** Internal endpoints used by Fintech Core. Vendor details never appear in requests or responses. */
export function orchestrateRoutes(deps: OrchestrateDeps) {
  return async (app: FastifyInstance) => {
    const send = (reply: import('fastify').FastifyReply, r: IntakeResponse) => {
      if (r.replay) reply.header('idempotent-replay', 'true');
      return reply.code(r.status).send(r.body);
    };
    const keyOf = (h: Record<string, unknown>) => (typeof h['x-idempotency-key'] === 'string' ? (h['x-idempotency-key'] as string) : undefined);

    app.post('/v1/orchestrate/payments', async (req, reply) => send(reply, await deps.intake.submitPayment(keyOf(req.headers), req.body)));
    app.post('/v1/orchestrate/kyc', async (req, reply) => send(reply, await deps.intake.submitKyc(keyOf(req.headers), req.body)));

    app.get<{ Params: { id: string } }>('/v1/orchestrate/transactions/:id', async (req, reply) => {
      if (!/^[0-9a-f-]{36}$/i.test(req.params.id)) return reply.code(400).send({ error: 'invalid_id' });
      const [t] = await deps.db.select().from(transactions).where(eq(transactions.id, req.params.id));
      if (!t) return reply.code(404).send({ error: 'not_found' });
      return {
        id: t.id, domain: t.domain, status: t.status, provider_used: t.providerUsed,
        failure_code: t.failureCode, state: t.state, attempts: t.providerAttempts,
        created_at: t.createdAt, updated_at: t.updatedAt,
      };
    });
  };
}

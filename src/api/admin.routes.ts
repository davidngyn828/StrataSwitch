import { timingSafeEqual } from 'node:crypto';
import type { FastifyInstance, FastifyReply, FastifyRequest } from 'fastify';
import { and, eq, sql } from 'drizzle-orm';
import { z } from 'zod';
import { routingPolicies } from '../db/schema.js';
import type { CircuitBreaker } from '../engine/circuit-breaker.js';
import type { DlqService } from '../engine/dlq.service.js';
import type { ReconciliationService } from '../engine/reconciliation.service.js';
import type { AnyPgDb } from '../engine/idempotency.service.js';
import type { DbPolicyStore } from '../engine/routing-policy.store.js';
import { FallbackChainSchema, PolicyConditionsSchema, PolicyTargetsSchema } from '../engine/routing-policy.js';

export interface AdminDeps {
  /** Shared secret for the `x-admin-key` header. */
  apiKey: string;
  dlq: DlqService;
  reconciliation?: ReconciliationService;
  /** Routing control plane. Omit to leave `/admin/routes` and `/admin/circuits` unmounted. */
  routing?: {
    db: AnyPgDb;
    policies: Pick<DbPolicyStore, 'invalidate'>;
    breaker: CircuitBreaker;
    /** Provider ids a policy may reference (typically `registry.ids()`). */
    knownProviders: () => string[];
  };
}

const RoutePatchSchema = z
  .object({
    domain: z.enum(['KYC', 'PAYMENT', 'CARD']),
    name: z.string().min(1),
    targets: PolicyTargetsSchema.optional(),
    fallback_chain: FallbackChainSchema.optional(),
    conditions: PolicyConditionsSchema.optional(),
    enabled: z.boolean().optional(),
    priority: z.number().int().optional(),
    updated_by: z.string().min(1).max(100).optional(),
    /** Optimistic concurrency: reject if someone else changed the policy first. */
    expected_version: z.number().int().positive().optional(),
  })
  .strict()
  .refine((b) => ['targets', 'fallback_chain', 'conditions', 'enabled', 'priority'].some((k) => k in b), 'nothing to change');

const CircuitOverrideSchema = z.object({ override: z.enum(['FORCE_OPEN', 'FORCE_CLOSED']).nullable() }).strict();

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

    const rec = deps.reconciliation;
    if (rec) {
      app.get<{ Querystring: { limit?: string } }>('/admin/reconciliation', async (req) => ({ entries: await rec.list({ limit: req.query.limit ? Number(req.query.limit) : undefined }) }));
      const answer = (reply: FastifyReply, r: string) => (r === 'NOT_FOUND' ? reply.code(404).send({ error: 'not_awaiting_reconciliation' }) : r === 'CONFLICT' ? reply.code(409).send({ error: 'concurrent_change' }) : { result: r });
      app.post<{ Params: { id: string } }>('/admin/reconciliation/:id/retry', async (req, reply) => {
        if (!z.string().uuid().safeParse(req.params.id).success) return reply.code(400).send({ error: 'invalid_id' });
        return answer(reply, await rec.retry(req.params.id));
      });
      app.post<{ Params: { id: string } }>('/admin/reconciliation/:id/write-off', async (req, reply) => {
        const body = z.object({ by: z.string().min(1).max(100), reason: z.string().min(5).max(500) }).strict().safeParse(req.body ?? {});
        if (!body.success || !z.string().uuid().safeParse(req.params.id).success) return reply.code(400).send({ error: 'invalid_request', message: 'need uuid id and {by, reason}' });
        return answer(reply, await rec.writeOff(req.params.id, body.data.by, body.data.reason));
      });
    }

    const r = deps.routing;
    if (!r) return;

    app.get<{ Querystring: { domain?: string } }>('/admin/routes', async (req) => {
      const rows = await r.db.select().from(routingPolicies).orderBy(routingPolicies.domain, routingPolicies.priority);
      return { routes: rows.filter((p) => !req.query.domain || p.domain === req.query.domain) };
    });

    /**
     * Hot-swap routing. A single UPDATE (atomic, version bumped), then the cache is dropped so
     * this instance routes by the new policy on the very next command. Nothing is drained or
     * restarted: in-flight commands finish where they are (IN_FLIGHT pinning), new ones follow the new weights.
     */
    app.patch('/admin/routes', async (req, reply) => {
      const parsed = RoutePatchSchema.safeParse(req.body ?? {});
      if (!parsed.success) return reply.code(400).send({ error: 'invalid_request', issues: parsed.error.issues.map((i) => `${i.path.join('.')}: ${i.message}`) });
      const b = parsed.data;
      const known = new Set(r.knownProviders());
      const referenced = [...(b.targets ?? []).map((t) => t.provider), ...(b.fallback_chain ?? [])];
      const unknown = referenced.filter((p) => !known.has(p));
      if (unknown.length) return reply.code(400).send({ error: 'unknown_provider', providers: [...new Set(unknown)] });

      const set: Record<string, unknown> = { version: sql`${routingPolicies.version} + 1`, updatedAt: new Date(), updatedBy: b.updated_by ?? 'admin-api' };
      if (b.targets) set.targets = b.targets;
      if (b.fallback_chain) set.fallbackChain = b.fallback_chain;
      if (b.conditions) set.conditions = b.conditions;
      if (b.enabled !== undefined) set.enabled = b.enabled;
      if (b.priority !== undefined) set.priority = b.priority;

      const where = and(
        eq(routingPolicies.domain, b.domain),
        eq(routingPolicies.name, b.name),
        b.expected_version ? eq(routingPolicies.version, b.expected_version) : undefined,
      );
      const [row] = await r.db.update(routingPolicies).set(set).where(where).returning();
      if (!row) {
        const [exists] = await r.db.select({ version: routingPolicies.version }).from(routingPolicies).where(and(eq(routingPolicies.domain, b.domain), eq(routingPolicies.name, b.name)));
        return exists
          ? reply.code(409).send({ error: 'version_conflict', current_version: exists.version })
          : reply.code(404).send({ error: 'route_not_found' });
      }
      r.policies.invalidate();
      return { route: row };
    });

    app.get<{ Params: { key: string } }>('/admin/circuits/:key', async (req) => ({ key: req.params.key, ...(await r.breaker.snapshot(req.params.key)) }));

    /** `key` is `<provider>:KYC` or `<provider>:<RAIL>`. */
    app.put<{ Params: { key: string } }>('/admin/circuits/:key', async (req, reply) => {
      const body = CircuitOverrideSchema.safeParse(req.body ?? {});
      if (!body.success) return reply.code(400).send({ error: 'invalid_request', issues: body.error.issues.map((i) => i.message) });
      await r.breaker.setOverride(req.params.key, body.data.override);
      return { key: req.params.key, ...(await r.breaker.snapshot(req.params.key)) };
    });
  };
}

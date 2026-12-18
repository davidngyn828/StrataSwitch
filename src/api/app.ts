import Fastify, { type FastifyInstance } from 'fastify';
import type { Env } from '../config/env.js';

export interface AppDeps {
  env: Pick<Env, 'LOG_LEVEL' | 'NODE_ENV'>;
  /** Readiness probes keyed by dependency name; each resolves or throws. */
  readiness?: Record<string, () => Promise<unknown>>;
}

export function buildApp({ env, readiness = {} }: AppDeps): FastifyInstance {
  const app = Fastify({
    logger: env.NODE_ENV === 'test' ? false : { level: env.LOG_LEVEL },
    // Webhook signatures are computed over raw bytes; routes added later will opt into raw body.
    bodyLimit: 1_048_576,
  });

  // Liveness: process is up.
  app.get('/health', async () => ({ status: 'ok' }));

  // Readiness: dependencies reachable.
  app.get('/ready', async (_req, reply) => {
    const checks = await Promise.all(
      Object.entries(readiness).map(async ([name, probe]) => {
        try {
          await probe();
          return [name, 'ok'] as const;
        } catch (err) {
          app.log.warn({ err, dependency: name }, 'readiness probe failed');
          return [name, 'down'] as const;
        }
      }),
    );
    const ok = checks.every(([, s]) => s === 'ok');
    return reply.code(ok ? 200 : 503).send({ status: ok ? 'ok' : 'degraded', checks: Object.fromEntries(checks) });
  });

  return app;
}

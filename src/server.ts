import { loadEnv } from './config/env.js';
import { createDb } from './db/client.js';
import { buildApp } from './api/app.js';
import { buildRegistry } from './config/providers.js';
import { CircuitBreaker, CommandIntake, createRedis, DbPolicyStore, DlqService, ReconciliationService, IdempotencyService, WebhookDeduper, WebhookGateway } from './engine/index.js';

const env = loadEnv();
const { db, pool } = createDb(env.DATABASE_URL);
const redis = createRedis(env.REDIS_URL);
const registry = buildRegistry();
const gateway = new WebhookGateway({ db, registry, deduper: new WebhookDeduper(redis), log: (m, c) => console.warn(m, c ?? {}) });

const app = buildApp({
  env,
  readiness: { postgres: () => pool.query('select 1'), redis: () => redis.ping() },
  webhooks: gateway,
  admin: env.ADMIN_API_KEY
    ? {
        apiKey: env.ADMIN_API_KEY,
        dlq: new DlqService(db),
        reconciliation: new ReconciliationService(db),
        // Workers poll policies (1s TTL), so a PATCH reaches them without a restart. Breaker state lives in Redis, shared by all.
        routing: { db, policies: new DbPolicyStore(db), breaker: new CircuitBreaker(redis), knownProviders: () => registry.ids() },
      }
    : undefined,
  orchestrate: { db, intake: new CommandIntake(db, new IdempotencyService(db)) },
});

const shutdown = async (signal: string) => {
  app.log.info({ signal }, 'shutting down');
  await app.close();
  redis.disconnect();
  await pool.end();
  process.exit(0);
};
process.on('SIGINT', () => void shutdown('SIGINT'));
process.on('SIGTERM', () => void shutdown('SIGTERM'));

await app.listen({ port: env.PORT, host: env.HOST });

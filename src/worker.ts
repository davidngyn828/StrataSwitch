import { buildRegistry } from './config/providers.js';
import { loadEnv } from './config/env.js';
import { createDb } from './db/client.js';
import { CircuitBreaker, createRedis, DbPolicyStore, ReconciliationService, RouterService, TokenBucketRateLimiter } from './engine/index.js';
import { ALL_COMMAND_TOPICS, CORE_EVENT_TOPICS, KafkaBroker, OPS_TOPICS, OutboundWorker, OutboxRelay, WebhookWorker } from './messaging/index.js';
import { CANONICAL_EVENT_TOPICS, rawWebhookTopic, WEBHOOK_DLQ_TOPIC } from './canonical/index.js';

/**
 * Background process: outbox relay (DB → Kafka) + outbound command worker (Kafka → vendors).
 * Run several; the relay self-elects via an advisory lock, consumers share a group.
 * NOTE: needs a live Kafka/Redpanda (`npm run infra:up`); not exercised by the automated tests.
 */
const env = loadEnv();
const { db, pool } = createDb(env.DATABASE_URL);
const redis = createRedis(env.REDIS_URL);
const registry = buildRegistry();
const breaker = new CircuitBreaker(redis);
const router = new RouterService({ registry, policies: new DbPolicyStore(db), isCallable: (k) => breaker.isCallable(k) });
const worker = new OutboundWorker({
  db, registry, router, breaker, limiter: new TokenBucketRateLimiter(redis),
  log: (msg, ctx) => console.warn(msg, ctx ?? {}),
});

const kafka = new KafkaBroker({ brokers: env.KAFKA_BROKERS, clientId: env.KAFKA_CLIENT_ID });
const rawTopics = registry.ids().map(rawWebhookTopic);
await kafka.ensureTopics([...ALL_COMMAND_TOPICS, ...CORE_EVENT_TOPICS, ...new Set(Object.values(CANONICAL_EVENT_TOPICS)), ...rawTopics, WEBHOOK_DLQ_TOPIC, OPS_TOPICS.reconciliation]);

const producer = kafka.producer();
const relay = new OutboxRelay(db, producer, { onError: (err) => console.error('outbox relay error', err) });
const consumer = kafka.consumer();
const webhookConsumer = kafka.consumer();
const webhookWorker = new WebhookWorker({ db, registry, log: (msg, ctx) => console.warn(msg, ctx ?? {}) });

relay.start();

// Re-check payments/verifications a vendor may have executed but never confirmed. Safe on every instance (guarded updates).
const reconciliation = new ReconciliationService(db);
const sweeper = setInterval(() => {
  reconciliation.sweep().then(
    (r) => (r.requeued.length || r.escalated.length) && console.warn('reconciliation sweep', r),
    (err) => console.error('reconciliation sweep failed', err),
  );
}, 30_000);
await consumer.start({ groupId: 'strataswitch-outbound', topics: [...ALL_COMMAND_TOPICS], handler: async (m) => void (await worker.handle(m)) });
await webhookConsumer.start({ groupId: 'strataswitch-webhooks', topics: rawTopics, handler: async (m) => void (await webhookWorker.handle(m)) });
console.log('worker running');

const shutdown = async () => {
  clearInterval(sweeper);
  await consumer.stop();
  await webhookConsumer.stop();
  await relay.stop();
  await producer.close();
  redis.disconnect();
  await pool.end();
  process.exit(0);
};
process.on('SIGINT', () => void shutdown());
process.on('SIGTERM', () => void shutdown());

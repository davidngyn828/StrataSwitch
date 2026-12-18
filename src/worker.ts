import { buildRegistry } from './config/providers.js';
import { loadEnv } from './config/env.js';
import { createDb } from './db/client.js';
import { CircuitBreaker, createRedis, DbPolicyStore, RouterService, TokenBucketRateLimiter } from './engine/index.js';
import { ALL_COMMAND_TOPICS, CORE_EVENT_TOPICS, KafkaBroker, OutboundWorker, OutboxRelay } from './messaging/index.js';
import { CANONICAL_EVENT_TOPICS } from './canonical/index.js';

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
await kafka.ensureTopics([...ALL_COMMAND_TOPICS, ...CORE_EVENT_TOPICS, ...new Set(Object.values(CANONICAL_EVENT_TOPICS))]);

const producer = kafka.producer();
const relay = new OutboxRelay(db, producer, { onError: (err) => console.error('outbox relay error', err) });
const consumer = kafka.consumer();

relay.start();
await consumer.start({ groupId: 'strataswitch-outbound', topics: [...ALL_COMMAND_TOPICS], handler: (m) => worker.handle(m) });
console.log('worker running');

const shutdown = async () => {
  await consumer.stop();
  await relay.stop();
  await producer.close();
  redis.disconnect();
  await pool.end();
  process.exit(0);
};
process.on('SIGINT', () => void shutdown());
process.on('SIGTERM', () => void shutdown());

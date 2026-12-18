import { randomUUID } from 'node:crypto';
import { sql } from 'drizzle-orm';
import { CryptoUsdcAdapter, OnfidoAdapter, ProviderRegistry, SepaRailAAdapter, SumsubAdapter } from '../../src/adapters/index.js';
import { routingPolicies, type NewRoutingPolicy } from '../../src/db/schema.js';
import {
  CircuitBreaker, createRedis, DbPolicyStore, IdempotencyService, TokenBucketRateLimiter, RouterService, CommandIntake,
  paymentCircuitKey, type CircuitBreakerConfig, type Redis,
} from '../../src/engine/index.js';
import { ALL_COMMAND_TOPICS, InMemoryBroker, OutboundWorker, OutboxRelay, type BrokerMessage, type OutboundWorkerConfig } from '../../src/messaging/index.js';
import { startSandbox, type Sandbox } from './harness.js';
import { startTestDb } from './pg.js';
import { uniquePrefix } from './redis.js';

export const EU = ['AT', 'BE', 'DE', 'ES', 'FR', 'GB', 'IE', 'IT', 'NL', 'PT'];

export const DEFAULT_POLICIES: NewRoutingPolicy[] = [
  { name: 'eu-kyc', domain: 'KYC', priority: 10, conditions: { country: EU }, targets: [{ provider: 'sumsub', weight: 100 }], fallbackChain: ['onfido'] },
  { name: 'us-kyc', domain: 'KYC', priority: 20, conditions: { country: ['US'] }, targets: [{ provider: 'onfido', weight: 100 }], fallbackChain: [] },
  { name: 'sepa', domain: 'PAYMENT', priority: 10, conditions: { rail: ['SEPA_INST'] }, targets: [{ provider: 'sepa-rail-a', weight: 100 }], fallbackChain: ['sepa-rail-b'] },
  { name: 'usdc', domain: 'PAYMENT', priority: 20, conditions: { rail: ['USDC_SOL'] }, targets: [{ provider: 'crypto-usdc', weight: 100 }], fallbackChain: [] },
];

export interface StackOptions {
  breaker?: Partial<CircuitBreakerConfig>;
  worker?: Partial<OutboundWorkerConfig>;
  policies?: NewRoutingPolicy[] | null;
  brokerPartitions?: number;
}

/** Everything wired together against real Postgres (PGlite), real Redis and the real mock vendors. */
export async function buildStack(redisUrl: string, opts: StackOptions = {}) {
  const t = await startTestDb();
  const sandbox: Sandbox = await startSandbox();
  const redis: Redis = createRedis(redisUrl);
  const prefix = uniquePrefix();

  const sepaCfg = (id: string) => ({ id, baseUrl: sandbox.baseUrl, apiKey: 'k', webhookSecret: sandbox.secrets.sepaWebhookSecret, timeoutMs: 600 });
  const registry = new ProviderRegistry()
    .register(new SumsubAdapter({ baseUrl: sandbox.baseUrl, appToken: 't', webhookSecret: sandbox.secrets.sumsubWebhookSecret, timeoutMs: 600 }))
    .register(new OnfidoAdapter({ baseUrl: sandbox.baseUrl, apiToken: 't', webhookSecret: sandbox.secrets.onfidoWebhookSecret, timeoutMs: 600 }))
    .register(new SepaRailAAdapter(sepaCfg('sepa-rail-a')))
    .register(new SepaRailAAdapter(sepaCfg('sepa-rail-b')))
    .register(new CryptoUsdcAdapter({ baseUrl: sandbox.baseUrl, apiKey: 'k', webhookPublicKey: sandbox.secrets.cryptoPublicKey, timeoutMs: 600 }));

  const breaker = new CircuitBreaker(redis, { minRequests: 3, errorThreshold: 0.5, cooldownMs: 60_000, ...opts.breaker }, { prefix });
  /** Freeze with `clock.frozen = Date.now()` to make rate-limit tests deterministic. */
  const clock = { frozen: null as number | null };
  const limiter = new TokenBucketRateLimiter(redis, { prefix, now: () => clock.frozen ?? Date.now() });
  const policies = new DbPolicyStore(t.db, { ttlMs: 0 });
  const router = new RouterService({ registry, policies, isCallable: (k) => breaker.isCallable(k) });
  const idempotency = new IdempotencyService(t.db);
  const intake = new CommandIntake(t.db, idempotency);
  const broker = new InMemoryBroker(3, 5);
  const relay = new OutboxRelay(t.db, broker.producer(), { baseBackoffMs: 0 });
  const worker = new OutboundWorker({
    db: t.db, registry, router, breaker, limiter, sleep: async () => {},
    config: { maxRounds: 3, maxRateWaitMs: 0, ...opts.worker },
  });

  const seed = async (rows = opts.policies === undefined ? DEFAULT_POLICIES : opts.policies ?? []) => {
    if (rows.length) await t.db.insert(routingPolicies).values(rows);
  };

  const reset = async () => {
    await t.db.execute(sql`truncate table idempotency_keys, outbox_events, transactions, routing_policies, webhook_audit_logs restart identity cascade`);
    sandbox.chaos.reset();
    for (const v of Object.values(sandbox.vendors)) v.reset();
    await redis.flushdb();
    policies.invalidate();
    clock.frozen = null;
    broker.reset();
    delivered.clear();
  };

  /** Relay → deliver every not-yet-delivered command to the worker. Returns errors the worker threw (redeliveries). */
  const delivered = new Set<string>(); // topic/partition/offset (positions shift as partitions fill)
  const deliver = async (): Promise<unknown[]> => {
    await relay.flush();
    const msgs: BrokerMessage[] = ALL_COMMAND_TOPICS.flatMap((topic) => broker.messages(topic));
    const errors: unknown[] = [];
    for (const m of msgs) {
      const id = `${m.topic}/${m.partition}/${m.offset}`;
      if (delivered.has(id)) continue;
      delivered.add(id);
      await worker.handle(m).catch((e: unknown) => errors.push(e));
    }
    await relay.flush();
    return errors;
  };
  /** Re-deliver every command again (what a broker does after a thrown handler). */
  const redeliverAll = async (): Promise<unknown[]> => {
    const errors: unknown[] = [];
    for (const m of ALL_COMMAND_TOPICS.flatMap((topic) => broker.messages(topic))) await worker.handle(m).catch((e: unknown) => errors.push(e));
    await relay.flush();
    return errors;
  };

  const coreEvents = (topic: 'core.events.payment' | 'core.events.kyc') => broker.messages(topic).map((m) => JSON.parse(m.value));

  return {
    db: t.db, sandbox, redis, registry, breaker, limiter, policies, router, idempotency, intake, broker, relay, worker,
    clock, prefix, seed, reset, deliver, redeliverAll, coreEvents, paymentCircuitKey,
    async close() {
      await sandbox.close();
      redis.disconnect();
      await t.close();
    },
  };
}
export type Stack = Awaited<ReturnType<typeof buildStack>>;

let n = 0;
export const paymentBody = (over: Record<string, unknown> = {}) => ({
  rail: 'SEPA_INST', amount_minor_units: 12_500, currency: 'EUR',
  source_account: { type: 'IBAN', iban: 'DE89370400440532013000', holder_name: 'Acme GmbH' },
  destination_account: { type: 'IBAN', iban: 'FR1420041010050500013M02606', holder_name: 'Ada Lovelace' },
  ...over,
});
export const kycBody = (country = 'DE', userId = `user-${++n}-${randomUUID().slice(0, 4)}`) => ({
  applicant: { external_user_id: userId, subject_type: 'INDIVIDUAL', first_name: 'Ada', last_name: 'Lovelace', country },
});
export const newKey = (p = 'k') => `${p}-${randomUUID()}`;

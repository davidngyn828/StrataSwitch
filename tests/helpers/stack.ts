import { randomUUID } from 'node:crypto';
import { sql } from 'drizzle-orm';
import { CryptoUsdcAdapter, OnfidoAdapter, ProviderRegistry, SepaRailAAdapter, SumsubAdapter } from '../../src/adapters/index.js';
import { routingPolicies, type NewRoutingPolicy } from '../../src/db/schema.js';
import {
  CircuitBreaker, ReconciliationService, createRedis, DbPolicyStore, IdempotencyService, TokenBucketRateLimiter, RouterService, CommandIntake,
  paymentCircuitKey, type CircuitBreakerConfig, type ReconciliationConfig, type Redis,
} from '../../src/engine/index.js';
import { ALL_COMMAND_TOPICS, InMemoryBroker, OutboundWorker, OutboxRelay, WebhookWorker, type BrokerMessage, type OutboundWorkerConfig, type WebhookWorkerConfig } from '../../src/messaging/index.js';
import { buildApp } from '../../src/api/app.js';
import { DlqService, WebhookDeduper, WebhookGateway } from '../../src/engine/index.js';
import { rawWebhookTopic } from '../../src/canonical/index.js';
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
  webhooks?: Partial<WebhookWorkerConfig>;
  reconciliation?: Partial<ReconciliationConfig>;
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
  /** Move `relayClock.at` forward to make delayed retries due; null = real time. */
  const relayClock = { at: null as number | null };
  const relay = new OutboxRelay(t.db, broker.producer(), { baseBackoffMs: 0, now: () => new Date(relayClock.at ?? Date.now()) });
  const worker = new OutboundWorker({
    db: t.db, registry, router, breaker, limiter, config: { maxRounds: 3, maxRateWaitMs: 0, retryBaseMs: 0, retryMaxMs: 0, ...opts.worker },
  });

  const deduper = new WebhookDeduper(redis, { prefix });
  const gateway = new WebhookGateway({ db: t.db, registry, deduper });
  const dlq = new DlqService(t.db);
  const reconciliation = new ReconciliationService(t.db, { baseDelayMs: 1_000, maxDelayMs: 60_000, maxSweeps: 3, maxAgeMs: 3_600_000, ...opts.reconciliation });
  const webhookWorker = new WebhookWorker({ db: t.db, registry, config: { maxAttempts: 3, retryBaseMs: 0, retryMaxMs: 0, ...opts.webhooks } });
  const ADMIN_KEY = 'admin-key-0123456789abcdef';
  const app = buildApp({
    env: { LOG_LEVEL: 'silent', NODE_ENV: 'test' },
    orchestrate: { intake, db: t.db }, webhooks: gateway, admin: { apiKey: ADMIN_KEY, dlq, reconciliation, routing: { db: t.db, policies, breaker, knownProviders: () => registry.ids() } },
  });
  await app.listen({ port: 0, host: '127.0.0.1' });
  const appUrl = `http://127.0.0.1:${(app.server.address() as { port: number }).port}`;
  const hookUrl = (provider: string) => `${appUrl}/webhooks/inbound/${provider}`;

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
    relayClock.at = null;
    broker.reset();
    delivered.clear();
    webhookDelivered.clear();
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
      await worker.handle(m).then((o) => o === 'RETRY' && errors.push('RETRY'), (e: unknown) => errors.push(e));
    }
    await relay.flush();
    return errors;
  };
  /** Re-deliver every command again (what a broker does after a thrown handler). */
  const redeliverAll = async (): Promise<unknown[]> => {
    const errors: unknown[] = [];
    for (const m of ALL_COMMAND_TOPICS.flatMap((topic) => broker.messages(topic))) await worker.handle(m).then((o) => o === 'RETRY' && errors.push('RETRY'), (e: unknown) => errors.push(e));
    await relay.flush();
    return errors;
  };

  /** Relay → webhook worker for raw webhooks not yet handled (or all of them again with `again`). */
  const webhookDelivered = new Set<string>();
  const deliverWebhooks = async (again = false): Promise<Array<{ outcome?: string; error?: unknown }>> => {
    await relay.flush();
    const results: Array<{ outcome?: string; error?: unknown }> = [];
    for (const m of registry.ids().flatMap((id) => broker.messages(rawWebhookTopic(id)))) {
      const id = `${m.topic}/${m.partition}/${m.offset}`;
      if (!again && webhookDelivered.has(id)) continue;
      webhookDelivered.add(id);
      results.push(await webhookWorker.handle(m).then((outcome) => ({ outcome }), (error: unknown) => ({ error })));
    }
    await relay.flush();
    return results;
  };

  /** Ask the sandbox vendor to mutate a resource and POST a signed webhook to our real gateway. */
  const emit = async (vendor: string, reference: string, state: Record<string, unknown>, o: { copies?: number; occurredAt?: string; eventId?: string } = {}) => {
    const res = await fetch(`${sandbox.baseUrl}/__sandbox/${vendor}/webhooks`, {
      method: 'POST', headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ callback_url: hookUrl(vendor), reference, state, copies: o.copies ?? 1, occurred_at: o.occurredAt, event_id: o.eventId }),
    });
    return (await res.json()) as { statuses: number[] };
  };

  const coreEvents = (topic: 'core.events.payment' | 'core.events.kyc') => broker.messages(topic).map((m) => JSON.parse(m.value));

  return {
    db: t.db, sandbox, redis, registry, breaker, limiter, policies, router, idempotency, intake, broker, relay, worker,
    app, appUrl, hookUrl, gateway, deduper, dlq, reconciliation, webhookWorker, ADMIN_KEY, deliverWebhooks, emit,
    clock, relayClock, prefix, seed, reset, deliver, redeliverAll, coreEvents, paymentCircuitKey,
    async close() {
      await app.close();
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

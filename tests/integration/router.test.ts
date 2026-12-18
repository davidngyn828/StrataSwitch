import { eq } from 'drizzle-orm';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { InitiateVerificationRequestSchema, PaymentTransferRequestSchema } from '../../src/canonical/index.js';
import { routingPolicies } from '../../src/db/schema.js';
import { DbPolicyStore, NoRouteError, RouterService, matchesConditions, pickWeighted, stableFraction } from '../../src/engine/index.js';
import { redisAvailable, startTestRedis, type TestRedis } from '../helpers/redis.js';
import { buildStack, kycBody, newKey, paymentBody, type Stack } from '../helpers/stack.js';

describe('routing primitives', () => {
  it('matches any-of lists, ranges, and requires every key', () => {
    const c = { country: ['DE', 'FR'], amount_minor_units: { gte: 100, lt: 1000 } };
    expect(matchesConditions(c, { country: 'DE', amount_minor_units: 100 })).toBe(true);
    expect(matchesConditions(c, { country: 'DE', amount_minor_units: 1000 })).toBe(false);
    expect(matchesConditions(c, { country: 'US', amount_minor_units: 500 })).toBe(false);
    expect(matchesConditions(c, { country: 'DE' })).toBe(false);
    expect(matchesConditions({}, {})).toBe(true);
  });

  it('weighted picks follow cumulative weights and never choose weight 0', () => {
    const t = [{ provider: 'a', weight: 95 }, { provider: 'b', weight: 5 }, { provider: 'c', weight: 0 }];
    expect(pickWeighted(t, 0)).toBe('a');
    expect(pickWeighted(t, 0.949)).toBe('a');
    expect(pickWeighted(t, 0.951)).toBe('b');
    expect(pickWeighted(t, 0.999999)).toBe('b');
    expect(pickWeighted([{ provider: 'a', weight: 0 }, { provider: 'b', weight: 100 }], 0)).toBe('b');
  });

  it('stableFraction is deterministic, in [0,1), and roughly uniform', () => {
    expect(stableFraction('s', 'k')).toBe(stableFraction('s', 'k'));
    const xs = Array.from({ length: 4000 }, (_, i) => stableFraction('s', `key-${i}`));
    expect(xs.every((x) => x >= 0 && x < 1)).toBe(true);
    expect(xs.filter((x) => x < 0.5).length).toBeGreaterThan(1850);
    expect(xs.filter((x) => x < 0.5).length).toBeLessThan(2150);
  });
});

describe.skipIf(!redisAvailable)('RouterService (real DB + Redis + adapters)', () => {
  let tr: TestRedis | null;
  let s: Stack;
  const kyc = (country: string, key = newKey('kyc')) => InitiateVerificationRequestSchema.parse({ idempotency_key: key, ...kycBody(country) });
  const pay = (over: Record<string, unknown> = {}, key = newKey('pay')) => PaymentTransferRequestSchema.parse({ idempotency_key: key, ...paymentBody(over) });
  const ids = (d: { candidates: Array<{ providerId: string }> }) => d.candidates.map((c) => c.providerId);

  beforeAll(async () => {
    tr = await startTestRedis();
    s = await buildStack(tr!.url);
  });
  afterAll(async () => {
    await s?.close();
    await tr?.stop();
  });
  beforeEach(async () => {
    await s.reset();
    await s.seed();
  });

  it('EU applicants go to Sumsub with Onfido as fallback; US goes straight to Onfido', async () => {
    const eu = await s.router.routeKyc(kyc('DE'));
    expect(eu.candidates).toEqual([{ providerId: 'sumsub', role: 'selected' }, { providerId: 'onfido', role: 'fallback' }]);
    expect(eu.policy.name).toBe('eu-kyc');
    expect(ids(await s.router.routeKyc(kyc('US')))).toEqual(['onfido']);
  });

  it('SEPA goes to rail A then rail B; USDC to the crypto rail only', async () => {
    expect(ids(await s.router.routePayment(pay()))).toEqual(['sepa-rail-a', 'sepa-rail-b']);
    const usdc = PaymentTransferRequestSchema.parse({
      idempotency_key: newKey(), rail: 'USDC_SOL', amount_minor_units: 1_000_000, currency: 'USDC',
      source_account: { type: 'INTERNAL', account_id: 't' },
      destination_account: { type: 'CRYPTO_ADDRESS', network: 'SOLANA', address: '4Nd1mYQqXn7Zk8Zr1sT9vXq3pLw2eHcB5aJ6uKfD8gRt' },
    });
    expect(ids(await s.router.routePayment(usdc))).toEqual(['crypto-usdc']);
  });

  it('skips providers whose capabilities do not cover the request, and reports why', async () => {
    // Sumsub has no US support: a policy that wrongly lists it must not route a US applicant there.
    await s.db.update(routingPolicies).set({ conditions: { country: ['US'] }, priority: 1 }).where(eq(routingPolicies.name, 'eu-kyc'));
    const d = await s.router.routeKyc(kyc('US'));
    expect(d.skipped).toEqual([{ providerId: 'sumsub', reason: 'country US not supported' }]);
    expect(ids(d)).toEqual(['onfido']);
  });

  it('throws NoRouteError with reasons when nothing is eligible', async () => {
    const err = await s.router.routePayment(pay({ amount_minor_units: 10_000_001 })).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(NoRouteError);
    expect((err as NoRouteError).skipped.map((x) => x.reason)).toEqual(['amount exceeds provider limit', 'amount exceeds provider limit']);
    await expect(s.router.routeKyc(kyc('JP'))).rejects.toThrow(/no routing policy matches/);
  });

  it('first matching policy by priority wins; later ones are used only if the first has no eligible provider', async () => {
    await s.db.insert(routingPolicies).values({ name: 'vip', domain: 'KYC', priority: 1, conditions: { country: ['DE'] }, targets: [{ provider: 'onfido', weight: 100 }], fallbackChain: [] });
    expect(ids(await s.router.routeKyc(kyc('DE')))).toEqual(['onfido']);
    await s.breaker.setOverride('onfido:KYC', 'FORCE_OPEN');
    const d = await s.router.routeKyc(kyc('DE')); // vip has nobody healthy → falls through to eu-kyc
    expect(d.policy.name).toBe('eu-kyc');
  });

  it('health-aware: a hard-open circuit is excluded, an override-closed one is not', async () => {
    await s.breaker.setOverride('sepa-rail-a:SEPA_INST', 'FORCE_OPEN');
    const d = await s.router.routePayment(pay());
    expect(ids(d)).toEqual(['sepa-rail-b']);
    expect(d.skipped).toEqual([{ providerId: 'sepa-rail-a', reason: 'circuit open' }]);
    await s.breaker.setOverride('sepa-rail-a:SEPA_INST', null);
    expect(ids(await s.router.routePayment(pay()))).toEqual(['sepa-rail-a', 'sepa-rail-b']);
  });

  it('keeps an OPEN circuit routable once its cooldown elapsed so it can receive probes', async () => {
    let t = 1_000_000;
    const { CircuitBreaker } = await import('../../src/engine/index.js');
    const cb = new CircuitBreaker(s.redis, { minRequests: 1, cooldownMs: 1000 }, { prefix: `${s.prefix}x:`, now: () => t });
    const d = await cb.allow('p:r');
    await cb.record('p:r', { outcome: 'FAILURE', latencyMs: 1, probe: d.probe });
    expect(await cb.isCallable('p:r')).toBe(false);
    t += 1000;
    expect(await cb.isCallable('p:r')).toBe(true);
  });

  describe('canary and hot-swap', () => {
    const setTargets = async (a: number, b: number) => {
      await s.db.update(routingPolicies).set({ targets: [{ provider: 'sepa-rail-a', weight: a }, { provider: 'sepa-rail-b', weight: b }], fallbackChain: [], version: 2 }).where(eq(routingPolicies.name, 'sepa'));
      s.policies.invalidate();
    };
    const firstChoices = async (n: number) => {
      const counts: Record<string, number> = {};
      for (let i = 0; i < n; i++) {
        const first = (await s.router.routePayment(pay({}, `canary-${i}`))).candidates[0]!.providerId;
        counts[first] = (counts[first] ?? 0) + 1;
      }
      return counts;
    };

    it('95/5 split lands near 95/5 and the loser stays available as an alternate', async () => {
      await setTargets(95, 5);
      const counts = await firstChoices(600);
      expect(counts['sepa-rail-b']).toBeGreaterThan(10);
      expect(counts['sepa-rail-b']).toBeLessThan(55);
      const d = await s.router.routePayment(pay({}, 'canary-1'));
      expect(d.candidates).toHaveLength(2);
    });

    it('is sticky: the same idempotency key always routes the same way', async () => {
      await setTargets(50, 50);
      const first = await s.router.routePayment(pay({}, 'sticky-key'));
      for (let i = 0; i < 5; i++) expect((await s.router.routePayment(pay({}, 'sticky-key'))).candidates[0]).toEqual(first.candidates[0]);
    });

    it('100% → 0% hot swap takes effect on the next request with no restart', async () => {
      await setTargets(100, 0);
      expect(await firstChoices(40)).toEqual({ 'sepa-rail-a': 40 });
      await setTargets(0, 100);
      expect(await firstChoices(40)).toEqual({ 'sepa-rail-b': 40 });
    });
  });

  it('ignores malformed policy rows instead of failing routing, and reports them', async () => {
    const bad: string[] = [];
    const store = new DbPolicyStore(s.db, { ttlMs: 0, onInvalid: (r) => bad.push(r.name) });
    await s.db.insert(routingPolicies).values({ name: 'broken', domain: 'KYC', priority: 0, conditions: { nonsense: true }, targets: [], fallbackChain: [] });
    const router = new RouterService({ registry: s.registry, policies: store });
    expect(ids(await router.routeKyc(kyc('DE')))).toEqual(['sumsub', 'onfido']);
    expect(bad).toEqual(['broken']);
  });

  it('caches policies for ttlMs and refreshes after invalidate()', async () => {
    let now = 0;
    const store = new DbPolicyStore(s.db, { ttlMs: 1000, now: () => now });
    expect((await store.list('KYC')).map((p) => p.name)).toEqual(['eu-kyc', 'us-kyc']);
    await s.db.update(routingPolicies).set({ enabled: false }).where(eq(routingPolicies.name, 'us-kyc'));
    expect(await store.list('KYC')).toHaveLength(2); // stale within TTL
    store.invalidate();
    expect(await store.list('KYC')).toHaveLength(1);
    await s.db.update(routingPolicies).set({ enabled: true }).where(eq(routingPolicies.name, 'us-kyc'));
    now = 1000;
    expect(await store.list('KYC')).toHaveLength(2); // refreshed after TTL
  });
});

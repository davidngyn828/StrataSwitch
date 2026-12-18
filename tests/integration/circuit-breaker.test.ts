import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { ProviderError } from '../../src/adapters/index.js';
import { CircuitBreaker, createRedis, type CircuitBreakerConfig, type Redis, type TransitionEvent } from '../../src/engine/index.js';
import { fakeClock, redisAvailable, startTestRedis, uniquePrefix, type TestRedis } from '../helpers/redis.js';

let tr: TestRedis | null;
let redis: Redis;
beforeAll(async () => {
  tr = await startTestRedis();
  if (tr) redis = createRedis(tr.url);
});
afterAll(async () => {
  redis?.disconnect();
  await tr?.stop();
});

const K = 'sumsub:KYC';

function make(cfg: Partial<CircuitBreakerConfig> = {}, random = () => 0.99) {
  const clock = fakeClock();
  const events: TransitionEvent[] = [];
  const cb = new CircuitBreaker(
    redis,
    { minRequests: 5, errorThreshold: 0.5, cooldownMs: 30_000, halfOpenSuccesses: 2, minProbeIntervalMs: 5_000, ...cfg },
    { prefix: uniquePrefix(), now: clock.now, random, onTransition: (e) => events.push(e) },
  );
  const call = async (outcome: 'SUCCESS' | 'FAILURE', latencyMs = 10) => {
    const d = await cb.allow(K);
    if (d.allowed) await cb.record(K, { outcome, latencyMs, probe: d.probe });
    return d;
  };
  return { cb, clock, events, call };
}

const trip = async (h: ReturnType<typeof make>, n = 5) => {
  for (let i = 0; i < n; i++) await h.call('FAILURE');
};

describe.skipIf(!redisAvailable)('CircuitBreaker', () => {
  it('stays CLOSED below minRequests, even at 100% errors', async () => {
    const h = make();
    await trip(h, 4);
    expect((await h.cb.allow(K)).state).toBe('CLOSED');
  });

  it('opens after 5 straight failures and short-circuits the 6th call', async () => {
    const h = make();
    await trip(h, 5);
    const sixth = await h.cb.allow(K);
    expect(sixth).toMatchObject({ allowed: false, state: 'OPEN' });
    expect(h.events).toEqual([{ key: K, from: 'CLOSED', to: 'OPEN', reason: 'ERROR_RATE_OR_LATENCY' }]);
  });

  it('stays CLOSED when the error rate is under the threshold', async () => {
    const h = make();
    for (let i = 0; i < 6; i++) await h.call('SUCCESS');
    for (let i = 0; i < 4; i++) await h.call('FAILURE'); // 4/10 = 40% < 50%
    expect((await h.cb.allow(K)).allowed).toBe(true);
    expect((await h.cb.snapshot(K)).errorRate).toBeCloseTo(0.4);
  });

  it('only judges the rolling window: old failures age out', async () => {
    const h = make();
    await trip(h, 4);
    h.clock.advance(11_000); // beyond windowMs
    await h.call('FAILURE'); // 1 call in window → below minRequests
    expect((await h.cb.allow(K)).allowed).toBe(true);
    expect((await h.cb.snapshot(K)).windowTotal).toBe(1);
  });

  it('isolates circuits by key (provider × rail)', async () => {
    const h = make();
    await trip(h);
    expect((await h.cb.allow(K)).allowed).toBe(false);
    expect((await h.cb.allow('sumsub:OTHER')).allowed).toBe(true);
    expect((await h.cb.allow('onfido:KYC')).allowed).toBe(true);
  });

  describe('HALF_OPEN', () => {
    it('is entered only after the cooldown', async () => {
      const h = make();
      await trip(h);
      h.clock.advance(29_999);
      expect((await h.cb.allow(K)).state).toBe('OPEN');
      h.clock.advance(1);
      const d = await h.cb.allow(K); // minProbeIntervalMs satisfied (lastProbe=0) → probe
      expect(d).toMatchObject({ allowed: true, state: 'HALF_OPEN', probe: true });
      expect(h.events.at(-1)).toMatchObject({ from: 'OPEN', to: 'HALF_OPEN', reason: 'COOLDOWN_ELAPSED' });
    });

    it('samples probes at the configured rate and caps in-flight probes', async () => {
      let r = 0.99;
      const h = make({ minProbeIntervalMs: 60_000 }, () => r);
      await trip(h);
      h.clock.advance(30_000);
      expect((await h.cb.allow(K)).allowed).toBe(true); // first probe (interval since lastProbe=0 elapsed)
      r = 0.01; // would sample in, but one probe is already in flight
      expect((await h.cb.allow(K)).allowed).toBe(false);
    });

    it('rejects non-sampled traffic but guarantees a probe per minProbeInterval', async () => {
      const h = make({ minProbeIntervalMs: 5_000 });
      await trip(h);
      h.clock.advance(30_000);
      const p1 = await h.cb.allow(K);
      await h.cb.record(K, { outcome: 'SUCCESS', latencyMs: 5, probe: p1.probe });
      expect((await h.cb.allow(K)).allowed).toBe(false); // r=0.99 ≥ 5%, interval not elapsed
      h.clock.advance(5_000);
      expect((await h.cb.allow(K)).allowed).toBe(true);
    });

    it('closes after enough probe successes and starts with a clean window', async () => {
      const h = make({ halfOpenSuccesses: 2 });
      await trip(h);
      h.clock.advance(30_000);
      for (let i = 0; i < 2; i++) {
        const d = await h.cb.allow(K);
        expect(d.probe).toBe(true);
        await h.cb.record(K, { outcome: 'SUCCESS', latencyMs: 5, probe: true });
        h.clock.advance(5_000);
      }
      expect((await h.cb.snapshot(K)).state).toBe('CLOSED');
      expect(h.events.at(-1)).toMatchObject({ to: 'CLOSED', reason: 'PROBES_SUCCEEDED' });
      expect((await h.cb.snapshot(K)).windowTotal).toBe(0);
    });

    it('re-opens on a failed probe and restarts the cooldown', async () => {
      const h = make();
      await trip(h);
      h.clock.advance(30_000);
      const d = await h.cb.allow(K);
      await h.cb.record(K, { outcome: 'FAILURE', latencyMs: 5, probe: d.probe });
      expect(h.events.at(-1)).toMatchObject({ from: 'HALF_OPEN', to: 'OPEN', reason: 'PROBE_FAILED' });
      h.clock.advance(29_000);
      expect((await h.cb.allow(K)).state).toBe('OPEN');
    });

    it('recovers when a probe never reports back (crashed worker)', async () => {
      const h = make();
      await trip(h);
      h.clock.advance(30_000);
      expect((await h.cb.allow(K)).probe).toBe(true); // …and the worker dies
      h.clock.advance(31_000);
      expect((await h.cb.allow(K)).allowed).toBe(true);
    });

    it('ignores stragglers that were admitted before the trip', async () => {
      const h = make();
      const straggler = await h.cb.allow(K); // CLOSED, admitted
      await trip(h);
      h.clock.advance(30_000);
      await h.cb.allow(K); // probe
      await h.cb.record(K, { outcome: 'SUCCESS', latencyMs: 5, probe: straggler.probe }); // probe=false
      expect((await h.cb.snapshot(K)).halfOpenSuccesses).toBe(0);
    });
  });

  it('trips on p95 latency even when every call succeeds', async () => {
    const h = make({ p95ThresholdMs: 1000 });
    for (let i = 0; i < 5; i++) await h.call('SUCCESS', 2_000);
    expect((await h.cb.allow(K)).state).toBe('OPEN');
  });

  it('does not trip on fast calls and reports p95 in the snapshot', async () => {
    const h = make({ p95ThresholdMs: 1000 });
    for (let i = 0; i < 10; i++) await h.call('SUCCESS', 20);
    const s = await h.cb.snapshot(K);
    expect(s).toMatchObject({ state: 'CLOSED', p95LatencyMs: 50, windowTotal: 10 });
  });

  it('opens exactly once under 40 concurrent failures', async () => {
    const h = make({ minRequests: 5 });
    const decisions = await Promise.all(Array.from({ length: 40 }, () => h.cb.allow(K)));
    await Promise.all(decisions.map((d) => h.cb.record(K, { outcome: 'FAILURE', latencyMs: 5, probe: d.probe })));
    expect(h.events.filter((e) => e.to === 'OPEN')).toHaveLength(1);
  });

  describe('operator overrides', () => {
    it('FORCE_OPEN blocks traffic, FORCE_CLOSED ignores failures, null releases', async () => {
      const h = make();
      await h.cb.setOverride(K, 'FORCE_OPEN');
      expect((await h.cb.allow(K)).allowed).toBe(false);
      expect((await h.cb.snapshot(K)).override).toBe('FORCE_OPEN');

      await h.cb.setOverride(K, 'FORCE_CLOSED');
      await trip(h, 20);
      expect((await h.cb.allow(K)).allowed).toBe(true);

      await h.cb.setOverride(K, null);
      expect((await h.cb.snapshot(K)).override).toBeNull();
      await trip(h);
      expect((await h.cb.allow(K)).allowed).toBe(false);
    });

    it('reset() returns to a pristine CLOSED circuit', async () => {
      const h = make();
      await trip(h);
      await h.cb.reset(K);
      expect(await h.cb.snapshot(K)).toMatchObject({ state: 'CLOSED', windowTotal: 0, override: null });
    });
  });

  describe('execute()', () => {
    const providerErr = (kind: ConstructorParameters<typeof ProviderError>[0]['kind'], preExecution = false) =>
      new ProviderError({ providerId: 'sumsub', kind, preExecution, message: kind });

    it('returns the result and records success', async () => {
      const h = make();
      expect(await h.cb.execute(K, async () => 42)).toBe(42);
      expect((await h.cb.snapshot(K)).windowTotal).toBe(1);
    });

    it('opens on vendor health failures, then throws CIRCUIT_OPEN without calling the vendor', async () => {
      const h = make();
      const fn = vi.fn().mockRejectedValue(providerErr('SERVER_ERROR'));
      for (let i = 0; i < 5; i++) await expect(h.cb.execute(K, fn)).rejects.toMatchObject({ kind: 'SERVER_ERROR' });
      expect(fn).toHaveBeenCalledTimes(5);

      const err = await h.cb.execute(K, fn).catch((e: unknown) => e);
      expect(err).toBeInstanceOf(ProviderError);
      expect(err).toMatchObject({ kind: 'CIRCUIT_OPEN', preExecution: true, safeToFallback: true, isHealthFailure: false, providerId: 'sumsub' });
      expect(fn).toHaveBeenCalledTimes(5); // never reached the vendor
    });

    it('does not count vendor 4xx (REJECTED) against the circuit', async () => {
      const h = make();
      for (let i = 0; i < 20; i++) await h.cb.execute(K, async () => { throw providerErr('REJECTED', true); }).catch(() => {});
      expect((await h.cb.snapshot(K)).state).toBe('CLOSED');
      expect((await h.cb.snapshot(K)).windowFailures).toBe(0);
    });

    it('ignores non-provider exceptions (our bugs) for health, but still frees a probe slot', async () => {
      const h = make();
      for (let i = 0; i < 20; i++) await h.cb.execute(K, async () => { throw new TypeError('bug'); }).catch(() => {});
      expect((await h.cb.snapshot(K)).windowTotal).toBe(0);

      await trip(h);
      h.clock.advance(30_000);
      await h.cb.execute(K, async () => { throw new TypeError('bug'); }).catch(() => {});
      h.clock.advance(5_000);
      expect((await h.cb.allow(K)).allowed).toBe(true); // slot was released, not wedged
    });

    it('heals through execute() after the cooldown', async () => {
      const h = make({ halfOpenSuccesses: 1 });
      await trip(h);
      h.clock.advance(30_000);
      await h.cb.execute(K, async () => 'ok');
      expect((await h.cb.snapshot(K)).state).toBe('CLOSED');
    });
  });
});

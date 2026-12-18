import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createRedis, TokenBucketRateLimiter, limitFromCapabilities, type Redis } from '../../src/engine/index.js';
import { SumsubAdapter } from '../../src/adapters/index.js';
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

describe.skipIf(!redisAvailable)('TokenBucketRateLimiter', () => {
  const make = () => {
    const clock = fakeClock();
    return { clock, rl: new TokenBucketRateLimiter(redis, { prefix: uniquePrefix(), now: clock.now, sleep: clock.sleep }) };
  };

  it('allows a burst up to capacity then denies with a retry hint', async () => {
    const { rl } = make();
    for (let i = 0; i < 5; i++) expect((await rl.tryAcquire('v', { ratePerSec: 5 })).allowed).toBe(true);
    const denied = await rl.tryAcquire('v', { ratePerSec: 5 });
    expect(denied.allowed).toBe(false);
    expect(denied.retryAfterMs).toBe(200); // 1 token at 5/s
  });

  it('refills continuously with elapsed time, capped at burst', async () => {
    const { rl, clock } = make();
    const limit = { ratePerSec: 10, burst: 10 };
    for (let i = 0; i < 10; i++) await rl.tryAcquire('v', limit);
    expect((await rl.tryAcquire('v', limit)).allowed).toBe(false);
    clock.advance(300); // +3 tokens
    const results = await Promise.all([1, 2, 3, 4].map(() => rl.tryAcquire('v', limit)));
    expect(results.filter((r) => r.allowed)).toHaveLength(3);
    clock.advance(60_000);
    expect((await rl.tryAcquire('v', limit)).remaining).toBeCloseTo(9, 5); // capped at 10, minus 1
  });

  it('is atomic under concurrency: 50 parallel callers get exactly `burst` tokens', async () => {
    const { rl } = make();
    const results = await Promise.all(Array.from({ length: 50 }, () => rl.tryAcquire('v', { ratePerSec: 7, burst: 7 })));
    expect(results.filter((r) => r.allowed)).toHaveLength(7);
  });

  it('keeps vendors independent', async () => {
    const { rl } = make();
    for (let i = 0; i < 3; i++) await rl.tryAcquire('a', { ratePerSec: 3 });
    expect((await rl.tryAcquire('a', { ratePerSec: 3 })).allowed).toBe(false);
    expect((await rl.tryAcquire('b', { ratePerSec: 3 })).allowed).toBe(true);
  });

  it('acquire() throttles by waiting, and gives up when the wait exceeds the budget', async () => {
    const { rl, clock } = make();
    const limit = { ratePerSec: 2, burst: 2 };
    await rl.tryAcquire('v', limit);
    await rl.tryAcquire('v', limit);
    const t0 = clock.now();
    expect(await rl.acquire('v', limit, { maxWaitMs: 1000 })).toBe(true);
    expect(clock.now() - t0).toBe(500); // waited exactly one refill interval
    expect(await rl.acquire('v', limit, { maxWaitMs: 100 })).toBe(false); // next token is 500ms away
  });

  it('supports costs and rejects impossible ones', async () => {
    const { rl } = make();
    expect((await rl.tryAcquire('v', { ratePerSec: 10 }, 4)).remaining).toBeCloseTo(6, 5);
    await expect(rl.tryAcquire('v', { ratePerSec: 10 }, 11)).rejects.toThrow(RangeError);
    await expect(rl.tryAcquire('v', { ratePerSec: 0 })).rejects.toThrow(RangeError);
  });

  it('derives its limit from the adapter capability matrix', () => {
    const sumsub = new SumsubAdapter({ baseUrl: 'http://x', appToken: 't', webhookSecret: 's' });
    expect(limitFromCapabilities(sumsub.capabilities)).toEqual({ ratePerSec: 10 });
  });
});

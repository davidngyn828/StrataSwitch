import { describe, expect, it } from 'vitest';
import { ChaosController } from '../../src/sandbox/chaos.js';

function make(random = () => 0.5) {
  let t = 0;
  const slept: number[] = [];
  const chaos = new ChaosController({ now: () => t, random, sleep: async (ms) => void slept.push(ms) });
  return { chaos, slept, advance: (ms: number) => (t += ms) };
}

describe('ChaosController', () => {
  it('passes through by default and counts requests', async () => {
    const { chaos } = make();
    expect(await chaos.beforeHandle('v')).toBeNull();
    expect(chaos.stats('v')).toEqual({ received: 1, chaosFailures: 0 });
  });

  it('fails exactly the next N requests', async () => {
    const { chaos } = make();
    chaos.configure('v', { failNext: 2, failStatus: 500 });
    expect((await chaos.beforeHandle('v'))?.status).toBe(500);
    expect((await chaos.beforeHandle('v'))?.status).toBe(500);
    expect(await chaos.beforeHandle('v')).toBeNull();
  });

  it('applies latency and down', async () => {
    const { chaos, slept } = make();
    chaos.configure('v', { latencyMs: 250, down: true });
    expect((await chaos.beforeHandle('v'))?.status).toBe(503);
    expect(slept).toEqual([250]);
  });

  it('rate-limits per fixed one-second window', async () => {
    const { chaos, advance } = make();
    chaos.configure('v', { rateLimitPerSec: 2 });
    expect(await chaos.beforeHandle('v')).toBeNull();
    expect(await chaos.beforeHandle('v')).toBeNull();
    const limited = await chaos.beforeHandle('v');
    expect(limited?.status).toBe(429);
    expect(limited?.headers?.['retry-after']).toBe('1');
    advance(1000);
    expect(await chaos.beforeHandle('v')).toBeNull();
  });

  it('errorRate uses the injected RNG', async () => {
    const low = make(() => 0.1);
    low.chaos.configure('v', { errorRate: 0.2 });
    expect((await low.chaos.beforeHandle('v'))?.status).toBe(500);
    const high = make(() => 0.9);
    high.chaos.configure('v', { errorRate: 0.2 });
    expect(await high.chaos.beforeHandle('v')).toBeNull();
  });

  it('consumes failAfterCommit one at a time and isolates vendors', () => {
    const { chaos } = make();
    chaos.configure('a', { failAfterCommit: 1 });
    expect(chaos.consumeFailAfterCommit('b')).toBe(false);
    expect(chaos.consumeFailAfterCommit('a')).toBe(true);
    expect(chaos.consumeFailAfterCommit('a')).toBe(false);
  });

  it('reset clears config and counters', async () => {
    const { chaos } = make();
    chaos.configure('v', { down: true });
    await chaos.beforeHandle('v');
    chaos.reset('v');
    expect(chaos.get('v').down).toBe(false);
    expect(chaos.stats('v').received).toBe(0);
  });
});

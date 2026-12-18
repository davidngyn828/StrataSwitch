import type { Redis } from 'ioredis';
import type { PaymentCapabilities, KycCapabilities } from '../adapters/capabilities.js';

/**
 * Atomic token bucket. State = {tokens, ts}; refill is computed lazily from elapsed time on each
 * call, so there is no background job and the whole check-and-take is one Lua step.
 * Time comes from the caller (`now`), so workers must have roughly synchronised clocks.
 */
const TOKEN_BUCKET_LUA = `
local now, capacity, refill, cost = tonumber(ARGV[1]), tonumber(ARGV[2]), tonumber(ARGV[3]), tonumber(ARGV[4])
local d = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens, ts = tonumber(d[1]), tonumber(d[2])
if tokens == nil then tokens = capacity; ts = now end
tokens = math.min(capacity, tokens + math.max(0, now - ts) / 1000 * refill)
ts = math.max(ts or now, now)
local allowed, retry = 0, 0
if tokens >= cost then tokens = tokens - cost; allowed = 1
else retry = math.ceil((cost - tokens) / refill * 1000) end
redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'ts', ts)
redis.call('PEXPIRE', KEYS[1], math.max(1000, math.ceil(capacity / refill * 1000) * 2))
return {allowed, tostring(tokens), retry}
`;

export interface RateLimit {
  /** Sustained tokens per second. */
  ratePerSec: number;
  /** Bucket size = largest burst. Defaults to one second of traffic. */
  burst?: number;
}

export interface AcquireResult {
  allowed: boolean;
  remaining: number;
  /** When denied: ms until enough tokens exist for this cost. */
  retryAfterMs: number;
}

export interface RateLimiterOptions {
  prefix?: string;
  now?: () => number;
  sleep?: (ms: number) => Promise<void>;
}

/** Derive a vendor's limit from its capability matrix. */
export function limitFromCapabilities(caps: Pick<KycCapabilities | PaymentCapabilities, 'maxRateLimitPerSec'>): RateLimit {
  return { ratePerSec: caps.maxRateLimitPerSec };
}

export class TokenBucketRateLimiter {
  private readonly prefix: string;
  private readonly now: () => number;
  private readonly sleep: (ms: number) => Promise<void>;

  constructor(private readonly redis: Redis, opts: RateLimiterOptions = {}) {
    this.prefix = opts.prefix ?? 'strata:';
    this.now = opts.now ?? Date.now;
    this.sleep = opts.sleep ?? ((ms) => new Promise((r) => setTimeout(r, ms)));
  }

  private redisKey(key: string): string {
    return `${this.prefix}rl:{${key}}`;
  }

  /** Take `cost` tokens if available; never waits. */
  async tryAcquire(key: string, limit: RateLimit, cost = 1): Promise<AcquireResult> {
    const burst = limit.burst ?? Math.max(1, Math.ceil(limit.ratePerSec));
    if (!(limit.ratePerSec > 0)) throw new RangeError('ratePerSec must be > 0');
    if (!(cost > 0) || cost > burst) throw new RangeError(`cost ${cost} must be in (0, burst=${burst}]`);
    const [allowed, remaining, retry] = (await this.redis.eval(
      TOKEN_BUCKET_LUA, 1, this.redisKey(key), this.now(), burst, limit.ratePerSec, cost,
    )) as [number, string, number];
    return { allowed: allowed === 1, remaining: Number(remaining), retryAfterMs: retry };
  }

  /**
   * Wait (throttle) for a token for up to `maxWaitMs`. Returns false when the wait would exceed the
   * budget: the caller should then shift to a secondary provider instead of hitting a 429.
   */
  async acquire(key: string, limit: RateLimit, opts: { maxWaitMs?: number; cost?: number } = {}): Promise<boolean> {
    const deadline = this.now() + (opts.maxWaitMs ?? 0);
    for (;;) {
      const r = await this.tryAcquire(key, limit, opts.cost ?? 1);
      if (r.allowed) return true;
      if (this.now() + r.retryAfterMs > deadline) return false;
      await this.sleep(r.retryAfterMs);
    }
  }

  async reset(key: string): Promise<void> {
    await this.redis.del(this.redisKey(key));
  }
}

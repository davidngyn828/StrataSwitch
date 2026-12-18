import type { Redis } from 'ioredis';
import { ProviderError } from '../adapters/errors.js';

export type CircuitState = 'CLOSED' | 'OPEN' | 'HALF_OPEN';
export type CircuitOverride = 'FORCE_OPEN' | 'FORCE_CLOSED';

export interface CircuitBreakerConfig {
  /** Rolling window over which the error rate is computed. */
  windowMs: number;
  bucketMs: number;
  /** Don't judge a window with fewer calls than this. */
  minRequests: number;
  /** Trip when failures/total >= this (0..1). */
  errorThreshold: number;
  /** Also trip when window p95 latency >= this (ms). 0 disables. Resolution = LATENCY_BOUNDS_MS. */
  p95ThresholdMs: number;
  /** OPEN → HALF_OPEN after this long. */
  cooldownMs: number;
  /** Fraction of calls let through as probes while HALF_OPEN. */
  halfOpenProbeRate: number;
  /** Guarantees recovery on low traffic: at least one probe per this interval. */
  minProbeIntervalMs: number;
  maxInflightProbes: number;
  /** Consecutive probe successes needed to close. */
  halfOpenSuccesses: number;
}

export const DEFAULT_BREAKER_CONFIG: Readonly<CircuitBreakerConfig> = {
  windowMs: 10_000,
  bucketMs: 1_000,
  minRequests: 10,
  errorThreshold: 0.3,
  p95ThresholdMs: 0,
  cooldownMs: 30_000,
  halfOpenProbeRate: 0.05,
  minProbeIntervalMs: 5_000,
  maxInflightProbes: 1,
  halfOpenSuccesses: 3,
};

/** Upper bounds of the latency histogram bins; a final overflow bin follows. */
export const LATENCY_BOUNDS_MS = [50, 100, 250, 500, 1000, 2500, 5000] as const;

export interface AllowDecision {
  allowed: boolean;
  state: CircuitState;
  /** This call is a half-open probe and MUST be reported back via `record`. */
  probe: boolean;
}

export type Outcome = 'SUCCESS' | 'FAILURE' | 'IGNORE';

export interface CircuitSnapshot {
  state: CircuitState;
  override: CircuitOverride | null;
  windowTotal: number;
  windowFailures: number;
  errorRate: number;
  p95LatencyMs: number;
  openedAt: number | null;
  halfOpenSuccesses: number;
}

export interface TransitionEvent {
  key: string;
  from: CircuitState;
  to: CircuitState;
  reason: 'ERROR_RATE_OR_LATENCY' | 'COOLDOWN_ELAPSED' | 'PROBES_SUCCEEDED' | 'PROBE_FAILED';
}

/*
 * All state changes happen inside Lua so concurrent workers can't double-trip or lose updates.
 * KEYS[1] = state hash, KEYS[2] = rolling-window hash (same {tag} → same cluster slot).
 * Window fields: "<bucket>|s" successes, "<bucket>|f" failures, "<bucket>|l<bin>" latency histogram.
 */
const LUA_PRELUDE = `
local BOUNDS = {${LATENCY_BOUNDS_MS.join(',')}}
local function summarize(wkey, curBucket, nBuckets)
  local all = redis.call('HGETALL', wkey)
  local total, failures = 0, 0
  local hist, histTotal = {}, 0
  for i = 1, #BOUNDS + 1 do hist[i] = 0 end
  local minBucket = curBucket - nBuckets + 1
  for i = 1, #all, 2 do
    local b, kind = string.match(all[i], '^(%d+)|(.+)$')
    if b == nil or tonumber(b) < minBucket then
      redis.call('HDEL', wkey, all[i])
    else
      local v = tonumber(all[i + 1])
      if kind == 's' then total = total + v
      elseif kind == 'f' then total = total + v; failures = failures + v
      else
        local idx = tonumber(string.sub(kind, 2)) + 1
        hist[idx] = hist[idx] + v; histTotal = histTotal + v
      end
    end
  end
  local p95 = 0
  if histTotal > 0 then
    local target, cum = histTotal * 0.95, 0
    for i = 1, #hist do
      cum = cum + hist[i]
      if cum >= target then p95 = BOUNDS[i] or (BOUNDS[#BOUNDS] * 2); break end
    end
  end
  return total, failures, p95
end
`;

// ARGV: now, cooldownMs, probeRate, rand, minProbeIntervalMs, maxInflight
// → {allowed, state, probe, transitionedFromOpen}
const ALLOW_LUA = `${LUA_PRELUDE}
local now, cooldown, probeRate, rand, minInterval, maxInflight =
  tonumber(ARGV[1]), tonumber(ARGV[2]), tonumber(ARGV[3]), tonumber(ARGV[4]), tonumber(ARGV[5]), tonumber(ARGV[6])
local st = redis.call('HMGET', KEYS[1], 'state', 'openedAt', 'inflight', 'lastProbeAt', 'forced')
local state, openedAt, inflight, lastProbe, forced = st[1] or 'CLOSED', tonumber(st[2]) or 0, tonumber(st[3]) or 0, tonumber(st[4]) or 0, st[5]
if forced == 'FORCE_OPEN' then return {0, 'OPEN', 0, 0} end
if forced == 'FORCE_CLOSED' then return {1, 'CLOSED', 0, 0} end
if state == 'CLOSED' then return {1, 'CLOSED', 0, 0} end
local moved = 0
if state == 'OPEN' then
  if now - openedAt < cooldown then return {0, 'OPEN', 0, 0} end
  redis.call('HSET', KEYS[1], 'state', 'HALF_OPEN', 'successes', 0, 'inflight', 0, 'lastProbeAt', 0)
  state, inflight, lastProbe, moved = 'HALF_OPEN', 0, 0, 1
end
-- A probe whose result never came back (crashed worker) must not wedge the breaker.
if inflight > 0 and now - lastProbe > cooldown then inflight = 0; redis.call('HSET', KEYS[1], 'inflight', 0) end
if inflight >= maxInflight then return {0, 'HALF_OPEN', 0, moved} end
if rand < probeRate or now - lastProbe >= minInterval then
  redis.call('HINCRBY', KEYS[1], 'inflight', 1)
  redis.call('HSET', KEYS[1], 'lastProbeAt', now)
  return {1, 'HALF_OPEN', 1, moved}
end
return {0, 'HALF_OPEN', 0, moved}
`;

// ARGV: now, outcome(1 ok/0 fail/2 ignore), latencyBin, probe, nBuckets, bucketMs, minRequests,
//       errorThreshold, p95Threshold, halfOpenSuccesses, windowTtlMs
// → {stateAfter, transition}  transition: 0 none, 1 half-open→closed, 2 half-open→open, 3 closed→open
const RECORD_LUA = `${LUA_PRELUDE}
local now, outcome, bin, probe = tonumber(ARGV[1]), tonumber(ARGV[2]), tonumber(ARGV[3]), tonumber(ARGV[4])
local nBuckets, bucketMs, minReq, errThr, p95Thr, needOk, ttl =
  tonumber(ARGV[5]), tonumber(ARGV[6]), tonumber(ARGV[7]), tonumber(ARGV[8]), tonumber(ARGV[9]), tonumber(ARGV[10]), tonumber(ARGV[11])
local st = redis.call('HMGET', KEYS[1], 'state', 'forced')
local state, forced = st[1] or 'CLOSED', st[2]
if forced == 'FORCE_CLOSED' or forced == 'FORCE_OPEN' then return {state, 0} end

if state == 'HALF_OPEN' then
  if probe ~= 1 then return {state, 0} end -- straggler from before the trip
  local inflight = tonumber(redis.call('HGET', KEYS[1], 'inflight')) or 0
  if inflight > 0 then redis.call('HINCRBY', KEYS[1], 'inflight', -1) end
  if outcome == 2 then return {state, 0} end
  if outcome == 0 then
    redis.call('HSET', KEYS[1], 'state', 'OPEN', 'openedAt', now, 'successes', 0, 'inflight', 0)
    redis.call('DEL', KEYS[2])
    return {'OPEN', 2}
  end
  local ok = redis.call('HINCRBY', KEYS[1], 'successes', 1)
  if ok >= needOk then
    redis.call('HSET', KEYS[1], 'state', 'CLOSED', 'successes', 0, 'inflight', 0)
    redis.call('DEL', KEYS[2])
    return {'CLOSED', 1}
  end
  return {state, 0}
end

if state == 'OPEN' or outcome == 2 then return {state, 0} end -- late result / ignored

local bucket = math.floor(now / bucketMs)
redis.call('HINCRBY', KEYS[2], bucket .. (outcome == 1 and '|s' or '|f'), 1)
redis.call('HINCRBY', KEYS[2], bucket .. '|l' .. bin, 1)
redis.call('PEXPIRE', KEYS[2], ttl)
local total, failures, p95 = summarize(KEYS[2], bucket, nBuckets)
if total >= minReq and (failures / total >= errThr or (p95Thr > 0 and p95 >= p95Thr)) then
  redis.call('HSET', KEYS[1], 'state', 'OPEN', 'openedAt', now, 'successes', 0, 'inflight', 0)
  redis.call('DEL', KEYS[2])
  return {'OPEN', 3}
end
return {'CLOSED', 0}
`;

// ARGV: now, nBuckets, bucketMs → {state, forced, openedAt, successes, total, failures, p95}
const SNAPSHOT_LUA = `${LUA_PRELUDE}
local st = redis.call('HMGET', KEYS[1], 'state', 'forced', 'openedAt', 'successes')
local total, failures, p95 = summarize(KEYS[2], math.floor(tonumber(ARGV[1]) / tonumber(ARGV[3])), tonumber(ARGV[2]))
return {st[1] or 'CLOSED', st[2] or '', st[3] or '', st[4] or '0', total, failures, p95}
`;

export interface CircuitBreakerOptions {
  prefix?: string;
  now?: () => number;
  /** Uniform [0,1); injectable for deterministic probe sampling. */
  random?: () => number;
  onTransition?: (e: TransitionEvent) => void;
}

/**
 * Distributed circuit breaker, one per `key` (convention: `${providerId}:${rail}`).
 * CLOSED tracks a rolling error-rate/p95 window → OPEN short-circuits → after cooldown HALF_OPEN
 * lets a few probes through → enough successes CLOSE it, any failure re-OPENs it.
 */
export class CircuitBreaker {
  private readonly cfg: CircuitBreakerConfig;
  private readonly prefix: string;
  private readonly now: () => number;
  private readonly random: () => number;
  private readonly onTransition?: (e: TransitionEvent) => void;

  constructor(private readonly redis: Redis, cfg: Partial<CircuitBreakerConfig> = {}, opts: CircuitBreakerOptions = {}) {
    this.cfg = { ...DEFAULT_BREAKER_CONFIG, ...cfg };
    this.prefix = opts.prefix ?? 'strata:';
    this.now = opts.now ?? Date.now;
    this.random = opts.random ?? Math.random;
    this.onTransition = opts.onTransition;
  }

  private keys(key: string): [string, string] {
    return [`${this.prefix}cb:{${key}}`, `${this.prefix}cb:{${key}}:w`];
  }

  async allow(key: string): Promise<AllowDecision> {
    const c = this.cfg;
    const [allowed, state, probe, moved] = (await this.redis.eval(
      ALLOW_LUA, 2, ...this.keys(key),
      this.now(), c.cooldownMs, c.halfOpenProbeRate, this.random(), c.minProbeIntervalMs, c.maxInflightProbes,
    )) as [number, CircuitState, number, number];
    if (moved) this.onTransition?.({ key, from: 'OPEN', to: 'HALF_OPEN', reason: 'COOLDOWN_ELAPSED' });
    return { allowed: allowed === 1, state, probe: probe === 1 };
  }

  /** Report the result of a call that `allow` admitted. Pass `probe` straight from the decision. */
  async record(key: string, result: { outcome: Outcome; latencyMs: number; probe: boolean }): Promise<CircuitState> {
    const c = this.cfg;
    const bin = LATENCY_BOUNDS_MS.findIndex((b) => result.latencyMs <= b);
    const [state, transition] = (await this.redis.eval(
      RECORD_LUA, 2, ...this.keys(key),
      this.now(), result.outcome === 'SUCCESS' ? 1 : result.outcome === 'FAILURE' ? 0 : 2,
      bin === -1 ? LATENCY_BOUNDS_MS.length : bin, result.probe ? 1 : 0,
      Math.ceil(c.windowMs / c.bucketMs), c.bucketMs, c.minRequests, c.errorThreshold, c.p95ThresholdMs,
      c.halfOpenSuccesses, c.windowMs * 2,
    )) as [CircuitState, number];
    const events: Record<number, [CircuitState, CircuitState, TransitionEvent['reason']]> = {
      1: ['HALF_OPEN', 'CLOSED', 'PROBES_SUCCEEDED'],
      2: ['HALF_OPEN', 'OPEN', 'PROBE_FAILED'],
      3: ['CLOSED', 'OPEN', 'ERROR_RATE_OR_LATENCY'],
    };
    const ev = events[transition];
    if (ev) this.onTransition?.({ key, from: ev[0], to: ev[1], reason: ev[2] });
    return state;
  }

  /**
   * Run `fn` under the breaker. Only vendor-health failures (`ProviderError.isHealthFailure`) count
   * against it: a vendor 4xx proves the vendor is up. Other thrown errors are our bugs: ignored.
   * @throws ProviderError(CIRCUIT_OPEN) – preExecution, so always safe to fall back.
   */
  async execute<T>(key: string, fn: () => Promise<T>): Promise<T> {
    const decision = await this.allow(key);
    if (!decision.allowed) {
      throw new ProviderError({
        providerId: key.split(':')[0] ?? key,
        kind: 'CIRCUIT_OPEN',
        preExecution: true,
        message: `circuit ${decision.state} for ${key}`,
      });
    }
    const started = this.now();
    try {
      const result = await fn();
      await this.record(key, { outcome: 'SUCCESS', latencyMs: this.now() - started, probe: decision.probe });
      return result;
    } catch (err) {
      const outcome: Outcome = !(err instanceof ProviderError) ? 'IGNORE' : err.isHealthFailure ? 'FAILURE' : 'SUCCESS';
      await this.record(key, { outcome, latencyMs: this.now() - started, probe: decision.probe });
      throw err;
    }
  }

  async snapshot(key: string): Promise<CircuitSnapshot> {
    const c = this.cfg;
    const [state, forced, openedAt, successes, total, failures, p95] = (await this.redis.eval(
      SNAPSHOT_LUA, 2, ...this.keys(key), this.now(), Math.ceil(c.windowMs / c.bucketMs), c.bucketMs,
    )) as [CircuitState, string, string, string, number, number, number];
    return {
      state,
      override: (forced as CircuitOverride) || null,
      windowTotal: total,
      windowFailures: failures,
      errorRate: total ? failures / total : 0,
      p95LatencyMs: p95,
      openedAt: openedAt ? Number(openedAt) : null,
      halfOpenSuccesses: Number(successes),
    };
  }

  /**
   * Cheap health check for routing: false only while the circuit is hard-open (cooldown not yet
   * elapsed) or pinned open. An OPEN circuit past its cooldown stays routable so it can receive
   * the probes that let it recover. Never consumes a probe slot.
   */
  async isCallable(key: string): Promise<boolean> {
    const s = await this.snapshot(key);
    if (s.override === 'FORCE_OPEN') return false;
    if (s.override === 'FORCE_CLOSED') return true;
    if (s.state === 'OPEN') return s.openedAt !== null && this.now() - s.openedAt >= this.cfg.cooldownMs;
    return true;
  }

  /** Operator override (admin API): pin a circuit open/closed, or pass null to release it. */
  async setOverride(key: string, mode: CircuitOverride | null): Promise<void> {
    const [stateKey] = this.keys(key);
    if (mode) await this.redis.hset(stateKey, 'forced', mode);
    else await this.redis.hdel(stateKey, 'forced');
  }

  /** Forget everything about `key` (back to CLOSED, empty window, no override). */
  async reset(key: string): Promise<void> {
    await this.redis.del(...this.keys(key));
  }
}

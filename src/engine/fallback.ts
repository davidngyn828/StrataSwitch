import { ProviderError } from '../adapters/errors.js';
import type { CircuitBreaker } from './circuit-breaker.js';
import type { RateLimit, TokenBucketRateLimiter } from './rate-limiter.js';

export type AttemptOutcome =
  | 'IN_FLIGHT' // written BEFORE the call; if it is still here after a crash, the vendor may have acted
  | 'SUCCESS'
  | 'FALLBACK' // failed pre-execution (or retry-safe): next provider is allowed
  | 'AMBIGUOUS' // vendor may have executed: never fall back, retry the same vendor or reconcile
  | 'REJECTED' // vendor refused the request itself
  | 'ROUND_FAILED' // every candidate failed safely in this delivery
  | 'RECONCILE_RETRY' // marker: reconciler re-queued the command; rounds are counted from here
  | 'WRITE_OFF'; // marker: operator declared the outcome FAILED; the worker finalises it

export interface AttemptRecord {
  provider: string;
  outcome: AttemptOutcome;
  kind?: string;
  reason?: string;
  at: string;
}

export type ChainResult<T> =
  | { kind: 'OK'; providerId: string; result: T }
  | { kind: 'AMBIGUOUS'; providerId: string; error: ProviderError }
  | { kind: 'REJECTED'; providerId: string; error: ProviderError }
  | { kind: 'EXHAUSTED' };

export interface ChainOptions<T> {
  candidates: string[];
  circuitKey: (providerId: string) => string;
  rateLimit: (providerId: string) => RateLimit;
  call: (providerId: string) => Promise<T>;
  breaker: CircuitBreaker;
  limiter: TokenBucketRateLimiter;
  /** How long to wait for a rate-limit token before shifting to the next provider. */
  maxRateWaitMs?: number;
  now?: () => Date;
  /** Durable hook BEFORE the vendor is contacted. */
  beforeCall: (providerId: string) => Promise<void>;
  /** Durable hook with the resolved record: replaces the provider's IN_FLIGHT marker, or appends. */
  afterCall: (providerId: string, record: AttemptRecord) => Promise<void>;
}

/**
 * Try candidates in order. Moves on only when the failure proves (or the operation makes safe)
 * that the vendor did not act; stops at the first ambiguous outcome so a payment can't be sent twice.
 */
export async function executeChain<T>(o: ChainOptions<T>): Promise<ChainResult<T>> {
  const now = o.now ?? (() => new Date());
  const rec = (provider: string, outcome: AttemptOutcome, extra: Partial<AttemptRecord> = {}): AttemptRecord => ({
    provider, outcome, at: now().toISOString(), ...extra,
  });

  for (const providerId of o.candidates) {
    // Quota first: shifting to another provider beats eating a 429.
    const gotToken = await o.limiter.acquire(providerId, o.rateLimit(providerId), { maxWaitMs: o.maxRateWaitMs ?? 250 });
    if (!gotToken) {
      // Not contacted → no IN_FLIGHT marker (a crash here must not pin the command to this vendor).
      await o.afterCall(providerId, rec(providerId, 'FALLBACK', { kind: 'RATE_LIMITED_LOCAL', reason: 'no token within wait budget' }));
      continue;
    }

    await o.beforeCall(providerId);
    try {
      const result = await o.breaker.execute(o.circuitKey(providerId), () => o.call(providerId));
      await o.afterCall(providerId, rec(providerId, 'SUCCESS'));
      return { kind: 'OK', providerId, result };
    } catch (err) {
      if (!(err instanceof ProviderError)) throw err; // our bug: leave IN_FLIGHT behind (conservative)
      const info = { kind: err.kind, reason: err.message };
      if (err.kind === 'REJECTED') {
        await o.afterCall(providerId, rec(providerId, 'REJECTED', info));
        return { kind: 'REJECTED', providerId, error: err };
      }
      if (err.safeToFallback) {
        await o.afterCall(providerId, rec(providerId, 'FALLBACK', info));
        continue;
      }
      await o.afterCall(providerId, rec(providerId, 'AMBIGUOUS', info));
      return { kind: 'AMBIGUOUS', providerId, error: err };
    }
  }
  return { kind: 'EXHAUSTED' };
}

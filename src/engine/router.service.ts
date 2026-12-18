import { kycUnsupportedReason, paymentUnsupportedReason } from '../adapters/capabilities.js';
import type { ProviderRegistry } from '../adapters/registry.js';
import type { InitiateVerificationRequest, PaymentTransferRequest } from '../canonical/index.js';
import {
  factsForKyc, factsForPayment, matchesConditions, pickWeighted, stableFraction,
  type LoadedPolicy, type RoutingFacts,
} from './routing-policy.js';
import type { PolicyStore } from './routing-policy.store.js';

/** Circuit key convention: KYC is per provider, payments are per provider × rail. */
export const kycCircuitKey = (providerId: string) => `${providerId}:KYC`;
export const paymentCircuitKey = (providerId: string, rail: string) => `${providerId}:${rail}`;

export interface RouteCandidate {
  providerId: string;
  /** `selected` = the weighted/canary pick; `alternate` = other live targets; `fallback` = fallback chain. */
  role: 'selected' | 'alternate' | 'fallback';
}

export interface RouteDecision {
  policy: { id: string; name: string; version: number };
  /** Ordered: try first to last. */
  candidates: RouteCandidate[];
  skipped: Array<{ providerId: string; reason: string }>;
}

export class NoRouteError extends Error {
  constructor(
    readonly domain: string,
    readonly skipped: Array<{ policy: string; providerId: string; reason: string }>,
    readonly matchedPolicies: string[],
  ) {
    super(
      matchedPolicies.length
        ? `no eligible provider for ${domain} (policies tried: ${matchedPolicies.join(', ')})`
        : `no routing policy matches this ${domain} request`,
    );
    this.name = 'NoRouteError';
  }

  /**
   * True when a provider was excluded only because its circuit is open. That is a temporary outage
   * (retry later), unlike "no policy / no capable provider" which no amount of waiting fixes.
   */
  get transient(): boolean {
    return this.skipped.some((s) => s.reason === 'circuit open');
  }
}

export interface RouterDeps {
  registry: ProviderRegistry;
  policies: PolicyStore;
  /** Health gate, typically `breaker.isCallable`. Defaults to always callable. */
  isCallable?: (circuitKey: string) => Promise<boolean>;
}

/**
 * Policy-based routing: first matching policy (by priority) that yields at least one eligible
 * provider wins. Eligible = registered, capable of this exact request, circuit not hard-open.
 * Canary splits are sticky per request key so retries stay on one side of the split.
 */
export class RouterService {
  constructor(private readonly deps: RouterDeps) {}

  routeKyc(req: InitiateVerificationRequest): Promise<RouteDecision> {
    return this.route('KYC', factsForKyc(req), req.idempotency_key, (id) => {
      const p = this.deps.registry.listKyc().find((k) => k.id === id);
      return p ? { circuitKey: kycCircuitKey(id), unsupported: kycUnsupportedReason(p.capabilities, req) } : null;
    });
  }

  routePayment(req: PaymentTransferRequest): Promise<RouteDecision> {
    return this.route('PAYMENT', factsForPayment(req), req.idempotency_key, (id) => {
      const p = this.deps.registry.listPayment().find((k) => k.id === id);
      return p ? { circuitKey: paymentCircuitKey(id, req.rail), unsupported: paymentUnsupportedReason(p.capabilities, req) } : null;
    });
  }

  private async route(
    domain: LoadedPolicy['domain'],
    facts: RoutingFacts,
    stickyKey: string,
    inspect: (providerId: string) => { circuitKey: string; unsupported: string | null } | null,
  ): Promise<RouteDecision> {
    const policies = await this.deps.policies.list(domain);
    const allSkipped: Array<{ policy: string; providerId: string; reason: string }> = [];
    const matched: string[] = [];

    for (const policy of policies) {
      if (!matchesConditions(policy.conditions, facts)) continue;
      matched.push(policy.name);

      const selected = pickWeighted(policy.targets, stableFraction(policy.id, stickyKey));
      const alternates = policy.targets.filter((t) => t.weight > 0 && t.provider !== selected).sort((a, b) => b.weight - a.weight).map((t) => t.provider);
      const ordered = ([
        { providerId: selected, role: 'selected' as const },
        ...alternates.map((providerId) => ({ providerId, role: 'alternate' as const })),
        ...policy.fallbackChain.map((providerId) => ({ providerId, role: 'fallback' as const })),
      ] as RouteCandidate[]).filter((c, i, all) => all.findIndex((x) => x.providerId === c.providerId) === i);

      const candidates: RouteCandidate[] = [];
      const skipped: RouteDecision['skipped'] = [];
      for (const c of ordered) {
        const info = inspect(c.providerId);
        const reason = !info
          ? 'provider not registered'
          : info.unsupported
            ? info.unsupported
            : (await (this.deps.isCallable?.(info.circuitKey) ?? true))
              ? null
              : 'circuit open';
        if (reason) {
          skipped.push({ providerId: c.providerId, reason });
          allSkipped.push({ policy: policy.name, providerId: c.providerId, reason });
        } else candidates.push(c);
      }
      if (candidates.length) return { policy: { id: policy.id, name: policy.name, version: policy.version }, candidates, skipped };
    }
    throw new NoRouteError(domain, allSkipped, matched);
  }
}

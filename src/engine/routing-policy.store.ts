import { and, asc, eq } from 'drizzle-orm';
import { routingPolicies } from '../db/schema.js';
import type { AnyPgDb } from './idempotency.service.js';
import { FallbackChainSchema, PolicyConditionsSchema, PolicyTargetsSchema, type LoadedPolicy } from './routing-policy.js';

export interface PolicyStore {
  /** Enabled policies for a domain, ascending priority (first match wins). */
  list(domain: LoadedPolicy['domain']): Promise<LoadedPolicy[]>;
  /** Drop caches so the next read sees admin changes immediately. */
  invalidate(): void;
}

export interface DbPolicyStoreOptions {
  /** Max staleness across instances; same-process admin changes call `invalidate()` for 0. */
  ttlMs?: number;
  now?: () => number;
  /** A malformed row is skipped (never takes routing down) and reported here. */
  onInvalid?: (row: { id: string; name: string }, error: unknown) => void;
}

export class DbPolicyStore implements PolicyStore {
  private cache = new Map<string, { at: number; policies: LoadedPolicy[] }>();
  private readonly ttlMs: number;
  private readonly now: () => number;

  constructor(private readonly db: AnyPgDb, private readonly opts: DbPolicyStoreOptions = {}) {
    this.ttlMs = opts.ttlMs ?? 1_000;
    this.now = opts.now ?? Date.now;
  }

  invalidate(): void {
    this.cache.clear();
  }

  async list(domain: LoadedPolicy['domain']): Promise<LoadedPolicy[]> {
    const hit = this.cache.get(domain);
    if (hit && this.now() - hit.at < this.ttlMs) return hit.policies;

    const rows = await this.db
      .select()
      .from(routingPolicies)
      .where(and(eq(routingPolicies.domain, domain), eq(routingPolicies.enabled, true)))
      .orderBy(asc(routingPolicies.priority), asc(routingPolicies.name));

    const policies: LoadedPolicy[] = [];
    for (const r of rows) {
      try {
        policies.push({
          id: r.id, name: r.name, domain: r.domain, priority: r.priority, version: r.version,
          conditions: PolicyConditionsSchema.parse(r.conditions),
          targets: PolicyTargetsSchema.parse(r.targets),
          fallbackChain: FallbackChainSchema.parse(r.fallbackChain),
        });
      } catch (err) {
        this.opts.onInvalid?.({ id: r.id, name: r.name }, err);
      }
    }
    this.cache.set(domain, { at: this.now(), policies });
    return policies;
  }
}

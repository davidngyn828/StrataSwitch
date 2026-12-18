export interface ChaosConfig {
  /** Delay every request. Set above the adapter timeout to simulate a hang. */
  latencyMs: number;
  /** Answer everything with 503. */
  down: boolean;
  /** Fail the next N requests with `failStatus` *before* processing (nothing happened vendor-side). */
  failNext: number;
  failStatus: number;
  /** Probability 0..1 of a random pre-processing 500. */
  errorRate: number;
  /** Fixed-window limit; excess requests get 429 + Retry-After. null = unlimited. */
  rateLimitPerSec: number | null;
  /**
   * Process the next N POSTs fully (state is committed) but answer 500: the nasty ambiguous
   * case that causes double payments if a router falls back blindly.
   */
  failAfterCommit: number;
  /** Extra copies of every emitted webhook, on top of the one requested. */
  extraWebhookCopies: number;
}

export const DEFAULT_CHAOS: Readonly<ChaosConfig> = {
  latencyMs: 0,
  down: false,
  failNext: 0,
  failStatus: 500,
  errorRate: 0,
  rateLimitPerSec: null,
  failAfterCommit: 0,
  extraWebhookCopies: 0,
};

export interface ChaosStats {
  received: number;
  chaosFailures: number;
}

export interface ChaosResponse {
  status: number;
  body: unknown;
  headers?: Record<string, string>;
}

export interface ChaosOptions {
  now?: () => number;
  random?: () => number;
  sleep?: (ms: number) => Promise<void>;
}

export class ChaosController {
  private readonly configs = new Map<string, ChaosConfig>();
  private readonly counters = new Map<string, ChaosStats>();
  private readonly windows = new Map<string, { start: number; count: number }>();
  private readonly now: () => number;
  private readonly random: () => number;
  private readonly sleep: (ms: number) => Promise<void>;

  constructor(opts: ChaosOptions = {}) {
    this.now = opts.now ?? Date.now;
    this.random = opts.random ?? Math.random;
    this.sleep = opts.sleep ?? ((ms) => new Promise((r) => setTimeout(r, ms)));
  }

  get(vendor: string): ChaosConfig {
    let c = this.configs.get(vendor);
    if (!c) this.configs.set(vendor, (c = { ...DEFAULT_CHAOS }));
    return c;
  }

  configure(vendor: string, patch: Partial<ChaosConfig>): ChaosConfig {
    const next = { ...this.get(vendor), ...patch };
    this.configs.set(vendor, next);
    return next;
  }

  /** Clear chaos (and counters) for one vendor, or all. */
  reset(vendor?: string): void {
    const targets = vendor ? [vendor] : [...new Set([...this.configs.keys(), ...this.counters.keys()])];
    for (const v of targets) {
      this.configs.delete(v);
      this.counters.delete(v);
      this.windows.delete(v);
    }
  }

  stats(vendor: string): ChaosStats {
    let s = this.counters.get(vendor);
    if (!s) this.counters.set(vendor, (s = { received: 0, chaosFailures: 0 }));
    return s;
  }

  /** Run before the vendor handler. A non-null result short-circuits the request. */
  async beforeHandle(vendor: string): Promise<ChaosResponse | null> {
    const cfg = this.get(vendor);
    const stats = this.stats(vendor);
    stats.received++;

    if (cfg.latencyMs > 0) await this.sleep(cfg.latencyMs);

    const fail = (res: ChaosResponse) => {
      stats.chaosFailures++;
      return res;
    };

    if (cfg.down) return fail({ status: 503, body: { error: 'service_unavailable', chaos: 'down' } });

    if (cfg.rateLimitPerSec !== null) {
      const t = this.now();
      const w = this.windows.get(vendor);
      if (!w || t - w.start >= 1000) this.windows.set(vendor, { start: t, count: 1 });
      else if (++w.count > cfg.rateLimitPerSec) {
        return fail({ status: 429, body: { error: 'rate_limited', chaos: 'rate_limit' }, headers: { 'retry-after': '1' } });
      }
    }

    if (cfg.failNext > 0) {
      this.configs.set(vendor, { ...cfg, failNext: cfg.failNext - 1 });
      return fail({ status: cfg.failStatus, body: { error: 'injected_failure', chaos: 'fail_next' } });
    }

    if (cfg.errorRate > 0 && this.random() < cfg.errorRate) {
      return fail({ status: 500, body: { error: 'internal_error', chaos: 'error_rate' } });
    }
    return null;
  }

  /** After a POST was fully processed: should the response be replaced by a 500? Consumes one. */
  consumeFailAfterCommit(vendor: string): boolean {
    const cfg = this.get(vendor);
    if (cfg.failAfterCommit <= 0) return false;
    this.configs.set(vendor, { ...cfg, failAfterCommit: cfg.failAfterCommit - 1 });
    this.stats(vendor).chaosFailures++;
    return true;
  }
}

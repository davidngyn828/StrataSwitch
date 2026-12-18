export type ProviderErrorKind =
  | 'RATE_LIMITED' // 429
  | 'UNAVAILABLE' // 503
  | 'NETWORK' // could not reach vendor
  | 'TIMEOUT' // no response in time
  | 'SERVER_ERROR' // other 5xx
  | 'REJECTED' // 4xx: vendor refused the request itself
  | 'AUTH' // 401/403: our credentials/config
  | 'INVALID_RESPONSE' // 2xx but unparseable
  | 'CIRCUIT_OPEN'; // our breaker refused the call; the vendor was never contacted

export interface ProviderErrorInit {
  providerId: string;
  kind: ProviderErrorKind;
  message: string;
  httpStatus?: number;
  retryAfterMs?: number;
  /**
   * True only when we know the vendor did NOT act on the request (connection refused, 429, 503).
   * Timeouts and 500s are ambiguous: the vendor may have executed the call.
   */
  preExecution: boolean;
  /** True when the call has no side effect or is vendor-idempotent (e.g. KYC, GETs). */
  retrySafe?: boolean;
  cause?: unknown;
}

export class ProviderError extends Error {
  readonly providerId: string;
  readonly kind: ProviderErrorKind;
  readonly httpStatus?: number;
  readonly retryAfterMs?: number;
  readonly preExecution: boolean;
  /**
   * May the router send this same command to a *different* provider? Money movement: only when
   * pre-execution (otherwise reconcile first, or we risk a double payment).
   */
  readonly safeToFallback: boolean;

  constructor(init: ProviderErrorInit) {
    super(init.message, { cause: init.cause });
    this.name = 'ProviderError';
    this.providerId = init.providerId;
    this.kind = init.kind;
    this.httpStatus = init.httpStatus;
    this.retryAfterMs = init.retryAfterMs;
    this.preExecution = init.preExecution;
    // A vendor 4xx means the request itself is bad: another vendor would refuse it too.
    this.safeToFallback = init.kind !== 'REJECTED' && (init.preExecution || !!init.retrySafe);
  }

  /** Should this failure count towards the provider's circuit breaker? A vendor 4xx does not. */
  get isHealthFailure(): boolean {
    // CIRCUIT_OPEN is our own decision, not new evidence about the vendor.
    return this.kind !== 'REJECTED' && this.kind !== 'CIRCUIT_OPEN';
  }
}

/** Raised when an inbound webhook can't be verified/parsed/normalised → goes to the DLQ. */
export class WebhookParseError extends Error {
  constructor(
    readonly providerId: string,
    message: string,
    cause?: unknown,
  ) {
    super(message, { cause });
    this.name = 'WebhookParseError';
  }
}

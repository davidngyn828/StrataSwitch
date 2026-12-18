import type { z } from 'zod';
import { ProviderError } from './errors.js';

export interface VendorHttpOptions {
  providerId: string;
  baseUrl: string;
  timeoutMs?: number;
  headers?: Record<string, string>;
  fetchImpl?: typeof fetch;
}

export interface VendorRequest<T> {
  body?: unknown;
  headers?: Record<string, string>;
  /** Side-effect-free or vendor-idempotent call: every failure except 4xx may fall back. */
  retrySafe?: boolean;
  schema: z.ZodType<T>;
}

const CONNECT_ERROR_CODES = new Set(['ECONNREFUSED', 'ENOTFOUND', 'EAI_AGAIN']);

/** Thin fetch wrapper that turns every failure mode into a classified `ProviderError`. */
export class VendorHttpClient {
  private readonly fetchImpl: typeof fetch;
  private readonly timeoutMs: number;

  constructor(private readonly opts: VendorHttpOptions) {
    this.fetchImpl = opts.fetchImpl ?? fetch;
    this.timeoutMs = opts.timeoutMs ?? 5_000;
  }

  async request<T>(method: 'GET' | 'POST', path: string, req: VendorRequest<T>): Promise<T> {
    const { providerId } = this.opts;
    const retrySafe = req.retrySafe ?? false;
    const url = `${this.opts.baseUrl.replace(/\/$/, '')}${path}`;

    let res: Response;
    let text: string;
    try {
      res = await this.fetchImpl(url, {
        method,
        headers: {
          accept: 'application/json',
          ...(req.body !== undefined ? { 'content-type': 'application/json' } : {}),
          ...this.opts.headers,
          ...req.headers,
        },
        body: req.body === undefined ? undefined : JSON.stringify(req.body),
        signal: AbortSignal.timeout(this.timeoutMs),
      });
      text = await res.text();
    } catch (err) {
      const name = (err as { name?: string }).name;
      if (name === 'TimeoutError' || name === 'AbortError') {
        throw new ProviderError({
          providerId, kind: 'TIMEOUT', preExecution: false, retrySafe, cause: err,
          message: `${providerId}: no response within ${this.timeoutMs}ms`,
        });
      }
      const code = (err as { cause?: { code?: string } }).cause?.code;
      throw new ProviderError({
        providerId, kind: 'NETWORK', retrySafe, cause: err,
        // Connection never established → vendor cannot have acted. Resets mid-flight are ambiguous.
        preExecution: code !== undefined && CONNECT_ERROR_CODES.has(code),
        message: `${providerId}: network error${code ? ` (${code})` : ''}`,
      });
    }

    if (res.ok) {
      let json: unknown;
      try {
        json = text ? JSON.parse(text) : undefined;
      } catch (err) {
        throw new ProviderError({
          providerId, kind: 'INVALID_RESPONSE', preExecution: false, retrySafe,
          httpStatus: res.status, cause: err, message: `${providerId}: response is not JSON`,
        });
      }
      const parsed = req.schema.safeParse(json);
      if (!parsed.success) {
        throw new ProviderError({
          providerId, kind: 'INVALID_RESPONSE', preExecution: false, retrySafe,
          httpStatus: res.status, cause: parsed.error,
          message: `${providerId}: response failed validation: ${parsed.error.message}`,
        });
      }
      return parsed.data;
    }

    const retryAfter = Number(res.headers.get('retry-after'));
    const base = { providerId, httpStatus: res.status, retrySafe, message: `${providerId}: HTTP ${res.status} ${text.slice(0, 200)}` };
    if (res.status === 429) {
      throw new ProviderError({ ...base, kind: 'RATE_LIMITED', preExecution: true, retryAfterMs: Number.isFinite(retryAfter) && retryAfter > 0 ? retryAfter * 1000 : undefined });
    }
    if (res.status === 503) throw new ProviderError({ ...base, kind: 'UNAVAILABLE', preExecution: true });
    if (res.status >= 500) throw new ProviderError({ ...base, kind: 'SERVER_ERROR', preExecution: false });
    if (res.status === 401 || res.status === 403) throw new ProviderError({ ...base, kind: 'AUTH', preExecution: true });
    throw new ProviderError({ ...base, kind: 'REJECTED', preExecution: true });
  }
}

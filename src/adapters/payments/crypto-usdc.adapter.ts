import type { KeyObject } from 'node:crypto';
import { z } from 'zod';
import type { PaymentFailureCode, PaymentStatus, PaymentTransferRequest } from '../../canonical/index.js';
import type { PaymentCapabilities } from '../capabilities.js';
import { ProviderError } from '../errors.js';
import { buildPaymentEvent, parseJsonBody } from '../events.js';
import { VendorHttpClient } from '../http.js';
import type { IPaymentRailProvider, PaymentEventContext, PaymentUpdate, RawWebhook, WebhookMeta } from '../interfaces.js';
import { verifyEd25519 } from '../signing.js';

export interface CryptoUsdcConfig {
  baseUrl: string;
  apiKey: string;
  /** Vendor's Ed25519 public key (PEM or KeyObject) for webhook verification. */
  webhookPublicKey: KeyObject | string;
  timeoutMs?: number;
  /** Reject webhooks whose signed timestamp is older than this (replay protection). */
  webhookToleranceMs?: number;
  now?: () => number;
  fetchImpl?: typeof fetch;
}

const StateSchema = z.enum(['broadcast', 'confirmed', 'finalized', 'failed']);

const TransferSchema = z.object({
  id: z.string(),
  client_ref: z.string(),
  state: StateSchema,
  failure_code: z.string().nullish(),
  created_at: z.string(),
});

const WebhookSchema = z.object({
  id: z.string(),
  transfer_id: z.string(),
  state: StateSchema,
  failure_code: z.string().nullish(),
  occurred_at: z.string().datetime({ offset: true }),
});

const STATUS: Record<z.infer<typeof StateSchema>, PaymentStatus> = {
  broadcast: 'SUBMITTED',
  confirmed: 'PENDING',
  finalized: 'SETTLED',
  failed: 'FAILED',
};

const FAILURE: Record<string, PaymentFailureCode> = {
  insufficient_balance: 'INSUFFICIENT_FUNDS',
  blocked_address: 'COMPLIANCE_HOLD',
  network_congested: 'RAIL_UNAVAILABLE',
  invalid_address: 'INVALID_DESTINATION',
};

export function mapCryptoState(
  state: z.infer<typeof StateSchema>,
  failure: string | null | undefined,
): Pick<PaymentUpdate, 'status' | 'failureCode' | 'failureMessage'> {
  const status = STATUS[state];
  if (status !== 'FAILED') return { status };
  return { status, failureCode: (failure && FAILURE[failure]) || 'UNKNOWN', failureMessage: failure ?? undefined };
}

export class CryptoUsdcAdapter implements IPaymentRailProvider {
  readonly id = 'crypto-usdc';
  readonly kind = 'PAYMENT' as const;
  readonly capabilities: PaymentCapabilities = {
    maxRateLimitPerSec: 20,
    rails: ['USDC_SOL'],
    supportsInstantSepa: false,
    currencies: ['USDC'],
    maxAmountMinorUnits: 5_000_000_000_000, // 5M USDC at 6 decimals
  };
  private readonly http: VendorHttpClient;
  private readonly now: () => number;

  constructor(private readonly cfg: CryptoUsdcConfig) {
    this.now = cfg.now ?? Date.now;
    this.http = new VendorHttpClient({
      providerId: this.id,
      baseUrl: cfg.baseUrl,
      timeoutMs: cfg.timeoutMs,
      fetchImpl: cfg.fetchImpl,
      headers: { 'x-api-key': cfg.apiKey },
    });
  }

  async initiateTransfer(req: PaymentTransferRequest, ctx: { transferId: string }): Promise<PaymentUpdate> {
    const { source_account: src, destination_account: dst } = req;
    if (dst.type !== 'CRYPTO_ADDRESS') {
      throw new ProviderError({ providerId: this.id, kind: 'REJECTED', preExecution: true, message: 'destination must be a Solana address' });
    }
    const fromWallet = src.type === 'CRYPTO_ADDRESS' ? src.address : src.type === 'INTERNAL' ? src.account_id : undefined;
    if (!fromWallet) {
      throw new ProviderError({ providerId: this.id, kind: 'REJECTED', preExecution: true, message: 'source must be a wallet or internal account' });
    }
    // client_ref is the vendor-side idempotency key.
    const res = await this.http.request('POST', '/crypto-usdc/v1/transfers', {
      body: {
        client_ref: req.idempotency_key,
        chain: 'solana',
        asset: 'USDC',
        amount_atomic: String(req.amount_minor_units), // USDC canonical minor units are already 6-dp atomic units
        from_wallet: fromWallet,
        to_address: dst.address,
        memo: ctx.transferId,
      },
      schema: TransferSchema,
      retrySafe: false,
    });
    return { providerReference: res.id, updatedAt: res.created_at, ...mapCryptoState(res.state, res.failure_code) };
  }

  async getTransfer(providerReference: string): Promise<PaymentUpdate> {
    const res = await this.http.request('GET', `/crypto-usdc/v1/transfers/${encodeURIComponent(providerReference)}`, {
      schema: TransferSchema, retrySafe: true,
    });
    return { providerReference, updatedAt: new Date().toISOString(), ...mapCryptoState(res.state, res.failure_code) };
  }

  /** Signature covers `${timestamp}.${rawBody}`; stale timestamps are rejected as replays. */
  verifyWebhook(raw: RawWebhook): boolean {
    const ts = raw.headers['x-signature-timestamp'];
    if (!ts || !/^\d+$/.test(ts)) return false;
    const tolerance = this.cfg.webhookToleranceMs ?? 5 * 60_000;
    if (Math.abs(this.now() - Number(ts)) > tolerance) return false;
    return verifyEd25519(this.cfg.webhookPublicKey, `${ts}.${raw.body}`, raw.headers['x-signature-ed25519']);
  }

  extractWebhookMeta(raw: RawWebhook): WebhookMeta {
    const w = parseJsonBody(this.id, raw.body, WebhookSchema);
    return { providerReference: w.transfer_id, externalEventId: w.id, occurredAt: w.occurred_at };
  }

  toCanonicalEvent(raw: RawWebhook, ctx: PaymentEventContext) {
    const w = parseJsonBody(this.id, raw.body, WebhookSchema);
    const meta = this.extractWebhookMeta(raw);
    const update: PaymentUpdate = { providerReference: w.transfer_id, updatedAt: w.occurred_at, ...mapCryptoState(w.state, w.failure_code) };
    return buildPaymentEvent(this.id, ctx, update, meta);
  }
}

import { z } from 'zod';
import {
  minorUnitsToDecimalString,
  type PaymentFailureCode,
  type PaymentStatus,
  type PaymentTransferRequest,
} from '../../canonical/index.js';
import type { PaymentCapabilities } from '../capabilities.js';
import { ProviderError } from '../errors.js';
import { buildPaymentEvent, parseJsonBody } from '../events.js';
import { VendorHttpClient } from '../http.js';
import type { IPaymentRailProvider, PaymentEventContext, PaymentUpdate, RawWebhook, WebhookMeta } from '../interfaces.js';
import { verifyHmacSha256Hex } from '../signing.js';

export interface SepaRailAConfig {
  /** Provider id and URL prefix. Override to run several SEPA vendors (e.g. `sepa-rail-b`). */
  id?: string;
  baseUrl: string;
  apiKey: string;
  webhookSecret: string;
  timeoutMs?: number;
  fetchImpl?: typeof fetch;
}

/** ISO 20022 payment status codes. */
const IsoStatusSchema = z.enum(['PDNG', 'ACSP', 'ACSC', 'RJCT', 'RTRN']);

const TransferSchema = z.object({
  id: z.string(),
  status: IsoStatusSchema,
  reason_code: z.string().nullish(),
  created_at: z.string(),
});

const WebhookSchema = z.object({
  event_id: z.string(),
  type: z.literal('payment.status'),
  occurred_at: z.string().datetime({ offset: true }),
  data: z.object({ id: z.string(), status: IsoStatusSchema, reason_code: z.string().nullish() }),
});

const STATUS: Record<z.infer<typeof IsoStatusSchema>, PaymentStatus> = {
  PDNG: 'SUBMITTED', // received, not yet accepted
  ACSP: 'PENDING', // accepted, settlement in process
  ACSC: 'SETTLED',
  RJCT: 'FAILED',
  RTRN: 'RETURNED',
};

const REASON: Record<string, PaymentFailureCode> = {
  AM04: 'INSUFFICIENT_FUNDS',
  RR04: 'COMPLIANCE_HOLD',
  AC03: 'INVALID_DESTINATION',
  AC04: 'INVALID_DESTINATION',
  AM02: 'LIMIT_EXCEEDED',
  AM03: 'UNSUPPORTED_CORRIDOR',
  AB05: 'RAIL_UNAVAILABLE',
  AB06: 'RAIL_UNAVAILABLE',
};

export function mapSepaStatus(
  status: z.infer<typeof IsoStatusSchema>,
  reason: string | null | undefined,
): Pick<PaymentUpdate, 'status' | 'failureCode' | 'failureMessage'> {
  const mapped = STATUS[status];
  if (mapped !== 'FAILED') return { status: mapped };
  return { status: mapped, failureCode: (reason && REASON[reason]) || 'UNKNOWN', failureMessage: reason ? `ISO reason ${reason}` : undefined };
}

export class SepaRailAAdapter implements IPaymentRailProvider {
  readonly id: string;
  readonly kind = 'PAYMENT' as const;
  readonly capabilities: PaymentCapabilities = {
    maxRateLimitPerSec: 50,
    rails: ['SEPA_INST'],
    supportsInstantSepa: true,
    currencies: ['EUR'],
    maxAmountMinorUnits: 10_000_000, // €100,000 SCT Inst limit
    destinationCountries: ['AT', 'BE', 'DE', 'ES', 'FR', 'IE', 'IT', 'NL', 'PT'],
  };
  private readonly http: VendorHttpClient;

  constructor(private readonly cfg: SepaRailAConfig) {
    this.id = cfg.id ?? 'sepa-rail-a';
    this.http = new VendorHttpClient({
      providerId: this.id,
      baseUrl: cfg.baseUrl,
      timeoutMs: cfg.timeoutMs,
      fetchImpl: cfg.fetchImpl,
      headers: { authorization: `Bearer ${cfg.apiKey}` },
    });
  }

  async initiateTransfer(req: PaymentTransferRequest, ctx: { transferId: string }): Promise<PaymentUpdate> {
    const { source_account: src, destination_account: dst } = req;
    if (src.type !== 'IBAN' || dst.type !== 'IBAN') {
      throw new ProviderError({ providerId: this.id, kind: 'REJECTED', preExecution: true, message: 'SEPA requires IBAN accounts' });
    }
    // Vendor dedups on Idempotency-Key: re-sending to *this* provider can't double-pay.
    const res = await this.http.request('POST', `/${this.id}/v1/instant-credit-transfers`, {
      headers: { 'idempotency-key': req.idempotency_key },
      body: {
        end_to_end_id: ctx.transferId,
        amount: { value: minorUnitsToDecimalString(req.amount_minor_units, req.currency), currency: req.currency },
        debtor: { iban: src.iban, name: src.holder_name },
        creditor: { iban: dst.iban, name: dst.holder_name, bic: dst.bic },
        remittance_info: req.reference,
      },
      schema: TransferSchema,
      retrySafe: false,
    });
    return { providerReference: res.id, updatedAt: res.created_at, ...mapSepaStatus(res.status, res.reason_code) };
  }

  async getTransfer(providerReference: string): Promise<PaymentUpdate> {
    const res = await this.http.request('GET', `/${this.id}/v1/instant-credit-transfers/${encodeURIComponent(providerReference)}`, {
      schema: TransferSchema, retrySafe: true,
    });
    return { providerReference, updatedAt: new Date().toISOString(), ...mapSepaStatus(res.status, res.reason_code) };
  }

  verifyWebhook(raw: RawWebhook): boolean {
    return verifyHmacSha256Hex(this.cfg.webhookSecret, raw.body, raw.headers['x-sepa-signature']);
  }

  extractWebhookMeta(raw: RawWebhook): WebhookMeta {
    const w = parseJsonBody(this.id, raw.body, WebhookSchema);
    return { providerReference: w.data.id, externalEventId: w.event_id, occurredAt: w.occurred_at };
  }

  toCanonicalEvent(raw: RawWebhook, ctx: PaymentEventContext) {
    const w = parseJsonBody(this.id, raw.body, WebhookSchema);
    const meta = this.extractWebhookMeta(raw);
    const update: PaymentUpdate = { providerReference: w.data.id, updatedAt: w.occurred_at, ...mapSepaStatus(w.data.status, w.data.reason_code) };
    return buildPaymentEvent(this.id, ctx, update, meta);
  }
}

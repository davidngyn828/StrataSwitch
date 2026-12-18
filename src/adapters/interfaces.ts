import type {
  CanonicalEvent,
  IdentityVerification,
  InitiateVerificationRequest,
  KycRejectionReason,
  KycStatus,
  PaymentFailureCode,
  PaymentStatus,
  PaymentTransfer,
  PaymentTransferRequest,
  ProviderId,
} from '../canonical/index.js';
import type { KycCapabilities, PaymentCapabilities } from './capabilities.js';

/** Inbound webhook exactly as received. Header names must be lower-cased. */
export interface RawWebhook {
  body: string;
  headers: Record<string, string>;
}

/** Cheap, pre-normalisation facts used for dedup and for locating our own record. */
export interface WebhookMeta {
  /** Vendor's id for the applicant/check/payment: lookup key in `transactions`. */
  providerReference: string;
  /** Vendor event id when it sends one; otherwise the gateway dedups on a payload hash. */
  externalEventId?: string;
  occurredAt: string;
}

interface ProviderBase {
  readonly id: ProviderId;
  /** Verify the vendor's signature over the raw bytes. Never throws. */
  verifyWebhook(raw: RawWebhook): boolean;
  /** @throws WebhookParseError when the payload isn't a recognisable vendor event. */
  extractWebhookMeta(raw: RawWebhook): WebhookMeta;
}

// ---------- KYC ----------

/** Vendor state mapped into canonical vocabulary. */
export interface KycUpdate {
  providerReference: string;
  status: KycStatus;
  rejectionReasons: KycRejectionReason[];
  requiredActions: string[];
  updatedAt: string;
}

export interface KycEventContext {
  eventId: string;
  receivedAt: string;
  /** Our current canonical record; the webhook is overlaid onto it. */
  verification: IdentityVerification;
}

export type KycUpdatedEvent = Extract<CanonicalEvent, { event_type: 'kyc.updated' }>;

export interface IKycProvider extends ProviderBase {
  readonly kind: 'KYC';
  readonly capabilities: KycCapabilities;
  initiateVerification(req: InitiateVerificationRequest): Promise<KycUpdate>;
  getVerification(providerReference: string): Promise<KycUpdate>;
  /** @throws WebhookParseError when the vendor payload can't yield a valid canonical event. */
  toCanonicalEvent(raw: RawWebhook, ctx: KycEventContext): KycUpdatedEvent;
}

// ---------- Payments ----------

export interface PaymentUpdate {
  providerReference: string;
  status: PaymentStatus;
  failureCode?: PaymentFailureCode;
  failureMessage?: string;
  updatedAt: string;
}

export interface PaymentEventContext {
  eventId: string;
  receivedAt: string;
  transfer: PaymentTransfer;
}

export type PaymentEvent = Extract<CanonicalEvent, { event_type: 'payment.submitted' | 'payment.updated' }>;

export interface IPaymentRailProvider extends ProviderBase {
  readonly kind: 'PAYMENT';
  readonly capabilities: PaymentCapabilities;
  /**
   * Submit a transfer. Vendor-side idempotency uses `req.idempotency_key`, so retrying the
   * same provider is safe; sending to a different provider is only safe pre-execution.
   */
  initiateTransfer(req: PaymentTransferRequest, ctx: { transferId: string }): Promise<PaymentUpdate>;
  getTransfer(providerReference: string): Promise<PaymentUpdate>;
  toCanonicalEvent(raw: RawWebhook, ctx: PaymentEventContext): PaymentEvent;
}

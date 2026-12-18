import { z } from 'zod';
import {
  IsoDateTimeSchema,
  ProviderIdSchema,
  SCHEMA_VERSION,
  UuidSchema,
} from './common.schema.js';
import { IdentityVerificationSchema } from './kyc.schema.js';
import { PaymentTransferSchema } from './payment.schema.js';

/** Kafka topic for each canonical event type (`core.events.<domain>`). */
export const CANONICAL_EVENT_TOPICS = {
  'kyc.updated': 'core.events.kyc',
  'payment.submitted': 'core.events.payment',
  'payment.updated': 'core.events.payment',
} as const;

/**
 * Envelope shared by every canonical event. `entity_id` is the Kafka partition key so
 * all events for one verification/transfer are consumed in order.
 */
const envelope = {
  event_id: UuidSchema,
  schema_version: z.literal(SCHEMA_VERSION),
  entity_id: z.string().min(1),
  provider_id: ProviderIdSchema,
  /** Vendor's own event id; with provider_id it is the dedup key. */
  external_event_id: z.string().min(1).optional(),
  /** When it happened at the vendor. */
  occurred_at: IsoDateTimeSchema,
  /** When StrataSwitch ingested it. */
  received_at: IsoDateTimeSchema,
};

export const KycUpdatedEventSchema = z.object({
  ...envelope,
  event_type: z.literal('kyc.updated'),
  payload: IdentityVerificationSchema,
});

export const PaymentSubmittedEventSchema = z.object({
  ...envelope,
  event_type: z.literal('payment.submitted'),
  payload: PaymentTransferSchema,
});

export const PaymentUpdatedEventSchema = z.object({
  ...envelope,
  event_type: z.literal('payment.updated'),
  payload: PaymentTransferSchema,
});

/** Everything Fintech Core may consume. Adapters must produce output that parses here. */
export const CanonicalEventSchema = z.discriminatedUnion('event_type', [
  KycUpdatedEventSchema,
  PaymentSubmittedEventSchema,
  PaymentUpdatedEventSchema,
]);
export type CanonicalEvent = z.infer<typeof CanonicalEventSchema>;
export type CanonicalEventType = CanonicalEvent['event_type'];

export function topicForEvent(eventType: CanonicalEventType): string {
  return CANONICAL_EVENT_TOPICS[eventType];
}

/** Raw vendor webhook as published to `webhooks.raw.<provider>` before normalisation. */
export const RawWebhookMessageSchema = z.object({
  audit_log_id: UuidSchema,
  provider_id: ProviderIdSchema,
  external_event_id: z.string().optional(),
  received_at: IsoDateTimeSchema,
  headers: z.record(z.string(), z.string()),
  body: z.string(), // raw, unparsed: signatures are computed over exact bytes
});
export type RawWebhookMessage = z.infer<typeof RawWebhookMessageSchema>;

export const rawWebhookTopic = (providerId: string) => `webhooks.raw.${providerId}`;
export const WEBHOOK_DLQ_TOPIC = 'webhooks.dlq';

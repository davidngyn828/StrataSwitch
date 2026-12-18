import { ZodError } from 'zod';
import {
  KycUpdatedEventSchema,
  PaymentSubmittedEventSchema,
  PaymentUpdatedEventSchema,
  SCHEMA_VERSION,
} from '../canonical/index.js';
import { WebhookParseError } from './errors.js';
import type {
  KycEventContext,
  KycUpdate,
  KycUpdatedEvent,
  PaymentEvent,
  PaymentEventContext,
  PaymentUpdate,
  WebhookMeta,
} from './interfaces.js';

/** Overlay a vendor update on our canonical record and validate the result strictly. */
export function buildKycEvent(
  providerId: string,
  ctx: KycEventContext,
  update: KycUpdate,
  meta: WebhookMeta,
): KycUpdatedEvent {
  try {
    return KycUpdatedEventSchema.parse({
      event_id: ctx.eventId,
      schema_version: SCHEMA_VERSION,
      event_type: 'kyc.updated',
      entity_id: ctx.verification.external_user_id,
      provider_id: providerId,
      external_event_id: meta.externalEventId,
      occurred_at: meta.occurredAt,
      received_at: ctx.receivedAt,
      payload: {
        ...ctx.verification,
        status: update.status,
        rejection_reasons: update.rejectionReasons,
        required_actions: update.requiredActions,
        updated_at: update.updatedAt,
      },
    });
  } catch (err) {
    if (err instanceof ZodError) throw new WebhookParseError(providerId, `canonical KYC event invalid: ${err.message}`, err);
    throw err;
  }
}

export function buildPaymentEvent(
  providerId: string,
  ctx: PaymentEventContext,
  update: PaymentUpdate,
  meta: WebhookMeta,
): PaymentEvent {
  const eventType = update.status === 'SUBMITTED' ? 'payment.submitted' : 'payment.updated';
  const schema = eventType === 'payment.submitted' ? PaymentSubmittedEventSchema : PaymentUpdatedEventSchema;
  const { failure_code: _fc, failure_message: _fm, ...base } = ctx.transfer;
  try {
    return schema.parse({
      event_id: ctx.eventId,
      schema_version: SCHEMA_VERSION,
      event_type: eventType,
      entity_id: ctx.transfer.transfer_id,
      provider_id: providerId,
      external_event_id: meta.externalEventId,
      occurred_at: meta.occurredAt,
      received_at: ctx.receivedAt,
      payload: {
        ...base,
        status: update.status,
        provider_used: providerId,
        provider_reference: update.providerReference,
        ...(update.status === 'FAILED'
          ? { failure_code: update.failureCode ?? 'UNKNOWN', failure_message: update.failureMessage }
          : {}),
        updated_at: update.updatedAt,
      },
    }) as PaymentEvent;
  } catch (err) {
    if (err instanceof ZodError) throw new WebhookParseError(providerId, `canonical payment event invalid: ${err.message}`, err);
    throw err;
  }
}

/** Parse a vendor webhook body as JSON; anything else is a DLQ-worthy parse error. */
export function parseJsonBody<T>(providerId: string, body: string, schema: { safeParse(v: unknown): { success: true; data: T } | { success: false; error: ZodError } }): T {
  let json: unknown;
  try {
    json = JSON.parse(body);
  } catch (err) {
    throw new WebhookParseError(providerId, 'webhook body is not JSON', err);
  }
  const parsed = schema.safeParse(json);
  if (!parsed.success) throw new WebhookParseError(providerId, `unrecognised webhook payload: ${parsed.error.message}`, parsed.error);
  return parsed.data;
}

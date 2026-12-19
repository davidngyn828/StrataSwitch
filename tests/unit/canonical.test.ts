import { randomUUID } from 'node:crypto';
import { describe, expect, it } from 'vitest';
import {
  CanonicalEventSchema,
  IdentityVerificationSchema,
  KYC_TERMINAL_STATUSES,
  InitiateVerificationRequestSchema,
  PaymentTransferRequestSchema,
  PaymentTransferSchema,
  topicForEvent,
} from '../../src/canonical/index.js';

const now = new Date().toISOString();
const iban = (n: string) => ({ type: 'IBAN' as const, iban: n, holder_name: 'Ada Lovelace' });

const validPayment = {
  idempotency_key: 'pay-0001-abcd',
  rail: 'SEPA_INST',
  amount_minor_units: 12_500,
  currency: 'EUR',
  source_account: iban('DE89370400440532013000'),
  destination_account: iban('FR1420041010050500013M02606'),
};

describe('PaymentTransferRequest', () => {
  it('accepts a valid SEPA Instant transfer', () => {
    expect(PaymentTransferRequestSchema.safeParse(validPayment).success).toBe(true);
  });

  it.each([
    ['float amount', { amount_minor_units: 10.5 }],
    ['zero amount', { amount_minor_units: 0 }],
    ['negative amount', { amount_minor_units: -1 }],
    ['wrong currency for rail', { currency: 'USD' }],
    ['lowercase iban', { destination_account: iban('de89370400440532013000') }],
    [
      'crypto destination on SEPA',
      { destination_account: { type: 'CRYPTO_ADDRESS', network: 'SOLANA', address: '4Nd1mYQqXn7Zk8Zr1sT9vXq3pLw2eHcB5aJ6uKfD8gRt' } },
    ],
    ['short idempotency key', { idempotency_key: 'abc' }],
  ])('rejects %s', (_label, override) => {
    expect(PaymentTransferRequestSchema.safeParse({ ...validPayment, ...override }).success).toBe(false);
  });

  it('accepts USDC on Solana to a crypto address', () => {
    const r = PaymentTransferRequestSchema.safeParse({
      ...validPayment,
      rail: 'USDC_SOL',
      currency: 'USDC',
      destination_account: { type: 'CRYPTO_ADDRESS', network: 'SOLANA', address: '4Nd1mYQqXn7Zk8Zr1sT9vXq3pLw2eHcB5aJ6uKfD8gRt' },
    });
    expect(r.success).toBe(true);
  });
});

describe('PaymentTransfer state', () => {
  const base = {
    transfer_id: randomUUID(),
    idempotency_key: 'pay-0001-abcd',
    rail: 'SEPA_INST',
    amount_minor_units: 100,
    currency: 'EUR',
    source_account: iban('DE89370400440532013000'),
    destination_account: iban('FR1420041010050500013M02606'),
    created_at: now,
    updated_at: now,
  };

  it('requires failure_code when FAILED', () => {
    expect(PaymentTransferSchema.safeParse({ ...base, status: 'FAILED' }).success).toBe(false);
    expect(
      PaymentTransferSchema.safeParse({ ...base, status: 'FAILED', failure_code: 'COMPLIANCE_HOLD' }).success,
    ).toBe(true);
  });

  it('forbids failure_code on non-failed states', () => {
    expect(
      PaymentTransferSchema.safeParse({ ...base, status: 'SETTLED', failure_code: 'UNKNOWN' }).success,
    ).toBe(false);
  });
});

describe('InitiateVerificationRequest', () => {
  const individual = {
    idempotency_key: 'kyc-0001-abcd',
    applicant: { external_user_id: 'u_1', subject_type: 'INDIVIDUAL', first_name: 'Ada', last_name: 'Lovelace', country: 'DE' },
  };

  it('accepts an individual and applies defaults', () => {
    const r = InitiateVerificationRequestSchema.parse(individual);
    expect(r.level).toBe('basic');
    expect(r.required_documents).toEqual([]);
  });

  it('requires names for individuals and company name for businesses', () => {
    expect(
      InitiateVerificationRequestSchema.safeParse({
        ...individual,
        applicant: { external_user_id: 'u_1', subject_type: 'INDIVIDUAL', country: 'DE' },
      }).success,
    ).toBe(false);
    expect(
      InitiateVerificationRequestSchema.safeParse({
        ...individual,
        applicant: { external_user_id: 'b_1', subject_type: 'BUSINESS', country: 'DE' },
      }).success,
    ).toBe(false);
  });
});

describe('CanonicalEvent', () => {
  const kycEvent = {
    event_id: randomUUID(),
    schema_version: 1,
    event_type: 'kyc.updated',
    entity_id: 'u_1',
    provider_id: 'sumsub',
    external_event_id: 'evt-1',
    occurred_at: now,
    received_at: now,
    payload: {
      verification_id: randomUUID(),
      external_user_id: 'u_1',
      subject_type: 'INDIVIDUAL',
      status: 'APPROVED',
      provider_id: 'sumsub',
      provider_reference: 'applicant-123',
      created_at: now,
      updated_at: now,
    },
  };

  it('parses a kyc.updated event and routes it to core.events.kyc', () => {
    const ev = CanonicalEventSchema.parse(kycEvent);
    expect(ev.event_type).toBe('kyc.updated');
    expect(topicForEvent(ev.event_type)).toBe('core.events.kyc');
  });

  it('rejects vendor-specific statuses leaking into the canonical payload', () => {
    const bad = { ...kycEvent, payload: { ...kycEvent.payload, status: 'GREEN' } };
    expect(CanonicalEventSchema.safeParse(bad).success).toBe(false);
  });

  it('rejects an unknown event_type and wrong schema_version', () => {
    expect(CanonicalEventSchema.safeParse({ ...kycEvent, event_type: 'kyc.foo' }).success).toBe(false);
    expect(CanonicalEventSchema.safeParse({ ...kycEvent, schema_version: 2 }).success).toBe(false);
  });
});

describe('KYC FAILED status', () => {
  const base = {
    verification_id: '3f2b8c1e-6a4d-4e1b-9c55-0a1b2c3d4e5f', external_user_id: 'u1', subject_type: 'INDIVIDUAL', provider_id: 'strataswitch',
    provider_reference: 'none', created_at: now, updated_at: now,
  };
  it('requires a failure_code, and only allows one, when FAILED', () => {
    expect(IdentityVerificationSchema.safeParse({ ...base, status: 'FAILED' }).success).toBe(false);
    expect(IdentityVerificationSchema.safeParse({ ...base, status: 'FAILED', failure_code: 'PROVIDER_UNAVAILABLE' }).success).toBe(true);
    expect(IdentityVerificationSchema.safeParse({ ...base, status: 'REJECTED', failure_code: 'PROVIDER_UNAVAILABLE' }).success).toBe(false);
    expect(IdentityVerificationSchema.safeParse({ ...base, status: 'FAILED', failure_code: 'nope' }).success).toBe(false);
  });
  it('is terminal', () => {
    expect(KYC_TERMINAL_STATUSES).toContain('FAILED');
  });
});

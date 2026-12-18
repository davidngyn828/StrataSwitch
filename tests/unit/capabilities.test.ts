import { describe, expect, it } from 'vitest';
import { kycUnsupportedReason, paymentUnsupportedReason, OnfidoAdapter, SepaRailAAdapter, SumsubAdapter, CryptoUsdcAdapter } from '../../src/adapters/index.js';
import { InitiateVerificationRequestSchema, PaymentTransferRequestSchema } from '../../src/canonical/index.js';

const stub = { baseUrl: 'http://x', webhookSecret: 's' };
const sumsub = new SumsubAdapter({ ...stub, appToken: 't' });
const onfido = new OnfidoAdapter({ ...stub, apiToken: 't' });
const sepa = new SepaRailAAdapter({ ...stub, apiKey: 'k' });
const usdc = new CryptoUsdcAdapter({ baseUrl: 'http://x', apiKey: 'k', webhookPublicKey: '' });

const kyc = (country: string, extra: object = {}) =>
  InitiateVerificationRequestSchema.parse({
    idempotency_key: 'kyc-0001-abcd',
    applicant: { external_user_id: 'u1', subject_type: 'INDIVIDUAL', first_name: 'A', last_name: 'B', country },
    ...extra,
  });

describe('KYC capability matrix', () => {
  it('routes EU to Sumsub and US to Onfido only', () => {
    expect(kycUnsupportedReason(sumsub.capabilities, kyc('DE'))).toBeNull();
    expect(kycUnsupportedReason(sumsub.capabilities, kyc('US'))).toMatch(/country US/);
    expect(kycUnsupportedReason(onfido.capabilities, kyc('US'))).toBeNull();
  });

  it('flags unsupported documents', () => {
    expect(kycUnsupportedReason(onfido.capabilities, kyc('DE', { required_documents: ['PROOF_OF_ADDRESS'] }))).toMatch(/documents/);
  });

  it('flags business subjects for individual-only vendors', () => {
    const biz = InitiateVerificationRequestSchema.parse({
      idempotency_key: 'kyc-0002-abcd',
      applicant: { external_user_id: 'b1', subject_type: 'BUSINESS', company_name: 'Acme', country: 'DE' },
    });
    expect(kycUnsupportedReason(onfido.capabilities, biz)).toMatch(/BUSINESS/);
    expect(kycUnsupportedReason(sumsub.capabilities, biz)).toBeNull();
  });
});

describe('payment capability matrix', () => {
  const iban = (i: string) => ({ type: 'IBAN', iban: i, holder_name: 'X' });
  const sepaReq = (amount: number, dest = 'FR1420041010050500013M02606') =>
    PaymentTransferRequestSchema.parse({
      idempotency_key: 'pay-0001-abcd', rail: 'SEPA_INST', amount_minor_units: amount, currency: 'EUR',
      source_account: iban('DE89370400440532013000'), destination_account: iban(dest),
    });

  it('accepts SEPA Instant within limits', () => {
    expect(paymentUnsupportedReason(sepa.capabilities, sepaReq(100))).toBeNull();
  });

  it('rejects above the instant limit and outside the destination countries', () => {
    expect(paymentUnsupportedReason(sepa.capabilities, sepaReq(10_000_001))).toMatch(/limit/);
    expect(paymentUnsupportedReason(sepa.capabilities, sepaReq(100, 'GB29NWBK60161331926819'))).toMatch(/destination country GB/);
  });

  it('never offers SEPA traffic to the crypto rail', () => {
    expect(paymentUnsupportedReason(usdc.capabilities, sepaReq(100))).toMatch(/rail SEPA_INST/);
  });
});

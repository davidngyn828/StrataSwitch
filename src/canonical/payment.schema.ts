import { z } from 'zod';
import {
  IdempotencyKeySchema,
  IsoDateTimeSchema,
  MinorUnitsSchema,
  ProviderIdSchema,
  UuidSchema,
} from './common.schema.js';

export const PaymentRailSchema = z.enum(['SEPA_INST', 'SWIFT', 'USDC_SOL']);
export type PaymentRail = z.infer<typeof PaymentRailSchema>;

export const PaymentStatusSchema = z.enum([
  'QUEUED', // persisted, not yet sent to a provider
  'SUBMITTED', // provider acked
  'PENDING', // in flight on the rail
  'SETTLED',
  'FAILED',
  'RETURNED', // settled then reversed by the rail
]);
export type PaymentStatus = z.infer<typeof PaymentStatusSchema>;
export const PAYMENT_TERMINAL_STATUSES: readonly PaymentStatus[] = ['SETTLED', 'FAILED', 'RETURNED'];

export const PaymentFailureCodeSchema = z.enum([
  'INSUFFICIENT_FUNDS',
  'COMPLIANCE_HOLD',
  'RAIL_UNAVAILABLE',
  'INVALID_DESTINATION',
  'LIMIT_EXCEEDED',
  'UNSUPPORTED_CORRIDOR',
  'PROVIDER_ERROR',
  'UNKNOWN',
]);
export type PaymentFailureCode = z.infer<typeof PaymentFailureCodeSchema>;

const IbanSchema = z.string().regex(/^[A-Z]{2}\d{2}[A-Z0-9]{11,30}$/, 'IBAN, uppercase, no spaces');
const BicSchema = z.string().regex(/^[A-Z]{4}[A-Z]{2}[A-Z0-9]{2}([A-Z0-9]{3})?$/, 'BIC/SWIFT code');

/** Accounts are a tagged union so each rail validates the shape it actually needs. */
export const AccountRefSchema = z.discriminatedUnion('type', [
  z.object({
    type: z.literal('IBAN'),
    iban: IbanSchema,
    holder_name: z.string().min(1).max(140),
    bic: BicSchema.optional(),
  }),
  z.object({
    type: z.literal('SWIFT'),
    account_number: z.string().min(1).max(34),
    bic: BicSchema,
    holder_name: z.string().min(1).max(140),
    country: z.string().regex(/^[A-Z]{2}$/),
  }),
  z.object({
    type: z.literal('CRYPTO_ADDRESS'),
    network: z.enum(['SOLANA']),
    // Solana addresses are base58, 32–44 chars.
    address: z.string().regex(/^[1-9A-HJ-NP-Za-km-z]{32,44}$/),
  }),
  z.object({
    type: z.literal('INTERNAL'),
    account_id: z.string().min(1).max(64),
  }),
]);
export type AccountRef = z.infer<typeof AccountRefSchema>;

export const CurrencySchema = z.string().regex(/^[A-Z]{3,5}$/, 'ISO 4217 or asset ticker, uppercase');

/** Which currency and destination account types each rail accepts. */
export const RAIL_RULES: Record<PaymentRail, { currencies: readonly string[]; destinations: readonly AccountRef['type'][] }> = {
  SEPA_INST: { currencies: ['EUR'], destinations: ['IBAN'] },
  SWIFT: { currencies: ['USD', 'EUR', 'GBP', 'CHF', 'JPY'], destinations: ['SWIFT', 'IBAN'] },
  USDC_SOL: { currencies: ['USDC'], destinations: ['CRYPTO_ADDRESS'] },
};

/** Request from Fintech Core → StrataSwitch to move money. */
export const PaymentTransferRequestSchema = z
  .object({
    idempotency_key: IdempotencyKeySchema,
    rail: PaymentRailSchema,
    amount_minor_units: MinorUnitsSchema,
    currency: CurrencySchema,
    source_account: AccountRefSchema,
    destination_account: AccountRefSchema,
    reference: z.string().max(140).optional(),
    metadata: z.record(z.string(), z.string()).default({}),
  })
  .superRefine((req, ctx) => {
    const rule = RAIL_RULES[req.rail];
    if (!rule.currencies.includes(req.currency)) {
      ctx.addIssue({ code: 'custom', path: ['currency'], message: `${req.rail} does not support ${req.currency}` });
    }
    if (!rule.destinations.includes(req.destination_account.type)) {
      ctx.addIssue({
        code: 'custom',
        path: ['destination_account', 'type'],
        message: `${req.rail} cannot send to ${req.destination_account.type}`,
      });
    }
  });
export type PaymentTransferRequest = z.infer<typeof PaymentTransferRequestSchema>;

/** Canonical state of a transfer. Vendor-agnostic. */
export const PaymentTransferSchema = z
  .object({
    transfer_id: UuidSchema,
    idempotency_key: IdempotencyKeySchema,
    rail: PaymentRailSchema,
    amount_minor_units: MinorUnitsSchema,
    currency: CurrencySchema,
    source_account: AccountRefSchema,
    destination_account: AccountRefSchema,
    status: PaymentStatusSchema,
    failure_code: PaymentFailureCodeSchema.optional(),
    failure_message: z.string().optional(),
    provider_used: ProviderIdSchema.optional(),
    provider_reference: z.string().optional(),
    created_at: IsoDateTimeSchema,
    updated_at: IsoDateTimeSchema,
  })
  .superRefine((t, ctx) => {
    if (t.status === 'FAILED' && !t.failure_code) {
      ctx.addIssue({ code: 'custom', path: ['failure_code'], message: 'failure_code required when FAILED' });
    }
    if (t.status !== 'FAILED' && t.failure_code) {
      ctx.addIssue({ code: 'custom', path: ['failure_code'], message: 'failure_code only allowed when FAILED' });
    }
  });
export type PaymentTransfer = z.infer<typeof PaymentTransferSchema>;

/** Decimal places per currency: how many digits `amount_minor_units` carries after the point. */
export const CURRENCY_DECIMALS: Readonly<Record<string, number>> = {
  EUR: 2,
  USD: 2,
  GBP: 2,
  CHF: 2,
  JPY: 0,
  USDC: 6,
};

/** 12_500 EUR minor units → "125.00". Pure string maths: no floating point. */
export function minorUnitsToDecimalString(amount: number, currency: string): string {
  const decimals = CURRENCY_DECIMALS[currency];
  if (decimals === undefined) throw new Error(`Unknown currency decimals: ${currency}`);
  if (!Number.isSafeInteger(amount) || amount < 0) throw new Error(`Invalid minor-unit amount: ${amount}`);
  if (decimals === 0) return String(amount);
  const digits = String(amount).padStart(decimals + 1, '0');
  return `${digits.slice(0, -decimals)}.${digits.slice(-decimals)}`;
}

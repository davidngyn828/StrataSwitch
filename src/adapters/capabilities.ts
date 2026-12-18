import type {
  InitiateVerificationRequest,
  KycDocumentType,
  KycSubjectType,
  PaymentRail,
  PaymentTransferRequest,
} from '../canonical/index.js';

interface BaseCapabilities {
  /** Vendor API quota; feeds the Redis token bucket (Milestone 3). */
  maxRateLimitPerSec: number;
}

export interface KycCapabilities extends BaseCapabilities {
  supportedCountries: readonly string[];
  subjectTypes: readonly KycSubjectType[];
  documents: readonly KycDocumentType[];
}

export interface PaymentCapabilities extends BaseCapabilities {
  rails: readonly PaymentRail[];
  /** Settles in seconds (e.g. SEPA Instant). */
  supportsInstantSepa: boolean;
  currencies: readonly string[];
  /** Per-transfer ceiling in minor units. */
  maxAmountMinorUnits: number;
  /** ISO country of the destination account (IBAN prefix); omit = no restriction. */
  destinationCountries?: readonly string[];
}

/** `null` means supported; otherwise a human-readable reason the router can log. */
export function kycUnsupportedReason(caps: KycCapabilities, req: InitiateVerificationRequest): string | null {
  const { applicant } = req;
  if (!caps.supportedCountries.includes(applicant.country)) return `country ${applicant.country} not supported`;
  if (!caps.subjectTypes.includes(applicant.subject_type)) return `${applicant.subject_type} not supported`;
  const missing = req.required_documents.filter((d) => !caps.documents.includes(d));
  if (missing.length) return `documents not supported: ${missing.join(', ')}`;
  return null;
}

export function paymentUnsupportedReason(caps: PaymentCapabilities, req: PaymentTransferRequest): string | null {
  if (!caps.rails.includes(req.rail)) return `rail ${req.rail} not supported`;
  if (!caps.currencies.includes(req.currency)) return `currency ${req.currency} not supported`;
  if (req.amount_minor_units > caps.maxAmountMinorUnits) return `amount exceeds provider limit`;
  if (caps.destinationCountries && req.destination_account.type === 'IBAN') {
    const country = req.destination_account.iban.slice(0, 2);
    if (!caps.destinationCountries.includes(country)) return `destination country ${country} not supported`;
  }
  return null;
}

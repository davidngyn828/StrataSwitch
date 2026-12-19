import { z } from 'zod';
import {
  CountryCodeSchema,
  IdempotencyKeySchema,
  IsoDateTimeSchema,
  ProviderIdSchema,
  UuidSchema,
} from './common.schema.js';

export const KycSubjectTypeSchema = z.enum(['INDIVIDUAL', 'BUSINESS']);

export const KycStatusSchema = z.enum([
  'PENDING',
  'IN_REVIEW',
  'APPROVED',
  'REJECTED',
  'ACTION_REQUIRED',
  /**
   * The verification could not be carried out (vendors unavailable, request refused as malformed).
   * Says nothing about the person: unlike REJECTED it is not an identity decision, and Core may submit a new request.
   */
  'FAILED',
]);
export type KycStatus = z.infer<typeof KycStatusSchema>;

/** Terminal states never transition again (late/out-of-order events must be ignored). */
export const KYC_TERMINAL_STATUSES: readonly KycStatus[] = ['APPROVED', 'REJECTED', 'FAILED'];

export const KycFailureCodeSchema = z.enum([
  /** Every capable vendor was down / rate limited / circuit-open for the whole retry budget. */
  'PROVIDER_UNAVAILABLE',
  /** A vendor refused the request itself (validation, auth); retrying the same input will not help. */
  'REQUEST_REJECTED',
]);
export type KycFailureCode = z.infer<typeof KycFailureCodeSchema>;

export const KycDocumentTypeSchema = z.enum([
  'PASSPORT',
  'NATIONAL_ID',
  'DRIVING_LICENSE',
  'RESIDENCE_PERMIT',
  'PROOF_OF_ADDRESS',
  'SELFIE',
  'COMPANY_REGISTRATION',
  'UBO_DECLARATION',
  'OTHER',
]);

export const KycRejectionReasonSchema = z.enum([
  'DOCUMENT_UNREADABLE',
  'DOCUMENT_EXPIRED',
  'DOCUMENT_FORGED',
  'FACE_MISMATCH',
  'LIVENESS_FAILED',
  'SANCTIONS_MATCH',
  'PEP_MATCH',
  'UNSUPPORTED_COUNTRY',
  'DUPLICATE_IDENTITY',
  'OTHER',
]);

/** Normalised 0–100 risk score; 0 = lowest risk. Adapters rescale vendor scores. */
export const RiskScoreSchema = z.object({
  score: z.number().min(0).max(100),
  level: z.enum(['LOW', 'MEDIUM', 'HIGH']),
});

export const KycApplicantSchema = z.object({
  external_user_id: z.string().min(1).max(128), // Fintech Core's user id
  subject_type: KycSubjectTypeSchema,
  first_name: z.string().min(1).optional(),
  last_name: z.string().min(1).optional(),
  company_name: z.string().min(1).optional(),
  date_of_birth: z.string().regex(/^\d{4}-\d{2}-\d{2}$/).optional(),
  country: CountryCodeSchema,
  email: z.string().email().optional(),
});

/** Request from Fintech Core → StrataSwitch to start a verification. */
export const InitiateVerificationRequestSchema = z
  .object({
    idempotency_key: IdempotencyKeySchema,
    applicant: KycApplicantSchema,
    required_documents: z.array(KycDocumentTypeSchema).default([]),
    /** Verification level/flow name defined by Core; adapters map it to vendor levels. */
    level: z.string().min(1).max(64).default('basic'),
  })
  .superRefine((req, ctx) => {
    const a = req.applicant;
    if (a.subject_type === 'INDIVIDUAL' && (!a.first_name || !a.last_name)) {
      ctx.addIssue({ code: 'custom', path: ['applicant'], message: 'first_name and last_name required for INDIVIDUAL' });
    }
    if (a.subject_type === 'BUSINESS' && !a.company_name) {
      ctx.addIssue({ code: 'custom', path: ['applicant', 'company_name'], message: 'company_name required for BUSINESS' });
    }
  });
export type InitiateVerificationRequest = z.infer<typeof InitiateVerificationRequestSchema>;

/** Canonical state of a verification. Vendor-agnostic. */
export const IdentityVerificationSchema = z.object({
  verification_id: UuidSchema,
  external_user_id: z.string().min(1),
  subject_type: KycSubjectTypeSchema,
  status: KycStatusSchema,
  provider_id: ProviderIdSchema,
  provider_reference: z.string().min(1), // vendor's applicant/check id
  documents: z
    .array(
      z.object({
        type: KycDocumentTypeSchema,
        country: CountryCodeSchema.optional(),
        status: z.enum(['PENDING', 'ACCEPTED', 'REJECTED']),
      }),
    )
    .default([]),
  risk: RiskScoreSchema.optional(),
  rejection_reasons: z.array(KycRejectionReasonSchema).default([]),
  /** Why it could not be performed; present iff status = FAILED. */
  failure_code: KycFailureCodeSchema.optional(),
  /** What the user must do next when status = ACTION_REQUIRED. */
  required_actions: z.array(z.string()).default([]),
  created_at: IsoDateTimeSchema,
  updated_at: IsoDateTimeSchema,
}).superRefine((v, ctx) => {
  if (v.status === 'FAILED' && !v.failure_code) ctx.addIssue({ code: 'custom', path: ['failure_code'], message: 'failure_code required when FAILED' });
  if (v.status !== 'FAILED' && v.failure_code) ctx.addIssue({ code: 'custom', path: ['failure_code'], message: 'failure_code only allowed when FAILED' });
});
export type IdentityVerification = z.infer<typeof IdentityVerificationSchema>;

export type KycSubjectType = z.infer<typeof KycSubjectTypeSchema>;
export type KycDocumentType = z.infer<typeof KycDocumentTypeSchema>;
export type KycRejectionReason = z.infer<typeof KycRejectionReasonSchema>;

import { z } from 'zod';
import type { InitiateVerificationRequest, KycRejectionReason } from '../../canonical/index.js';
import type { KycCapabilities } from '../capabilities.js';
import { WebhookParseError } from '../errors.js';
import { buildKycEvent, parseJsonBody } from '../events.js';
import { VendorHttpClient } from '../http.js';
import type { IKycProvider, KycEventContext, KycUpdate, RawWebhook, WebhookMeta } from '../interfaces.js';
import { verifyHmacSha256Hex } from '../signing.js';
import { toAlpha3 } from './countries.js';

export interface SumsubAdapterConfig {
  baseUrl: string;
  appToken: string;
  webhookSecret: string;
  timeoutMs?: number;
  fetchImpl?: typeof fetch;
}

const ReviewResultSchema = z.object({
  reviewAnswer: z.enum(['GREEN', 'RED']),
  reviewRejectType: z.enum(['RETRY', 'FINAL']).optional(),
  rejectLabels: z.array(z.string()).default([]),
});

const ReviewStatusSchema = z.enum(['init', 'pending', 'queued', 'onHold', 'completed']);

const ApplicantSchema = z.object({
  id: z.string(),
  createdAt: z.string(),
  review: z.object({ reviewStatus: ReviewStatusSchema }),
});

const StatusSchema = z.object({
  reviewStatus: ReviewStatusSchema,
  reviewResult: ReviewResultSchema.optional(),
});

const WebhookSchema = z.object({
  type: z.string(),
  applicantId: z.string(),
  externalUserId: z.string().optional(),
  correlationId: z.string(),
  createdAtMs: z.number().int(),
  reviewStatus: ReviewStatusSchema,
  reviewResult: ReviewResultSchema.optional(),
});

const LABEL_TO_REASON: Record<string, KycRejectionReason> = {
  FORGERY: 'DOCUMENT_FORGED',
  BAD_PHOTO: 'DOCUMENT_UNREADABLE',
  EXPIRED_DOCUMENT: 'DOCUMENT_EXPIRED',
  SELFIE_MISMATCH: 'FACE_MISMATCH',
  LIVENESS_FAILED: 'LIVENESS_FAILED',
  SANCTIONS: 'SANCTIONS_MATCH',
  PEP: 'PEP_MATCH',
  DUPLICATE: 'DUPLICATE_IDENTITY',
};

/** Sumsub vocabulary → canonical. Shared by REST polling and webhooks. */
export function mapSumsubReview(
  review: { reviewStatus: z.infer<typeof ReviewStatusSchema>; reviewResult?: z.infer<typeof ReviewResultSchema> },
): Pick<KycUpdate, 'status' | 'rejectionReasons' | 'requiredActions'> {
  const none = { rejectionReasons: [], requiredActions: [] };
  switch (review.reviewStatus) {
    case 'init':
      return { status: 'PENDING', ...none };
    case 'pending':
    case 'queued':
    case 'onHold':
      return { status: 'IN_REVIEW', ...none };
    case 'completed': {
      const r = review.reviewResult;
      if (!r || r.reviewAnswer === 'GREEN') return { status: 'APPROVED', ...none };
      if (r.reviewRejectType === 'RETRY') return { status: 'ACTION_REQUIRED', rejectionReasons: [], requiredActions: r.rejectLabels };
      const reasons = r.rejectLabels.map((l) => LABEL_TO_REASON[l] ?? 'OTHER');
      return { status: 'REJECTED', rejectionReasons: [...new Set(reasons)], requiredActions: [] };
    }
  }
}

export class SumsubAdapter implements IKycProvider {
  readonly id = 'sumsub';
  readonly kind = 'KYC' as const;
  readonly capabilities: KycCapabilities = {
    maxRateLimitPerSec: 10,
    supportedCountries: ['AT', 'BE', 'DE', 'ES', 'FR', 'GB', 'IE', 'IT', 'NL', 'PT'], // no US
    subjectTypes: ['INDIVIDUAL', 'BUSINESS'],
    documents: ['PASSPORT', 'NATIONAL_ID', 'DRIVING_LICENSE', 'RESIDENCE_PERMIT', 'PROOF_OF_ADDRESS', 'SELFIE', 'COMPANY_REGISTRATION', 'UBO_DECLARATION'],
  };
  private readonly http: VendorHttpClient;

  constructor(private readonly cfg: SumsubAdapterConfig) {
    this.http = new VendorHttpClient({
      providerId: this.id,
      baseUrl: cfg.baseUrl,
      timeoutMs: cfg.timeoutMs,
      fetchImpl: cfg.fetchImpl,
      headers: { 'x-app-token': cfg.appToken },
    });
  }

  async initiateVerification(req: InitiateVerificationRequest): Promise<KycUpdate> {
    const a = req.applicant;
    const body =
      a.subject_type === 'INDIVIDUAL'
        ? {
            externalUserId: a.external_user_id,
            type: 'individual',
            email: a.email,
            info: { firstName: a.first_name, lastName: a.last_name, dob: a.date_of_birth, country: toAlpha3(a.country) },
          }
        : {
            externalUserId: a.external_user_id,
            type: 'company',
            email: a.email,
            info: { companyInfo: { companyName: a.company_name, country: toAlpha3(a.country) } },
          };
    // Sumsub returns the existing applicant for a repeated externalUserId+level: retry-safe.
    const res = await this.http.request('POST', `/sumsub/resources/applicants?levelName=${encodeURIComponent(req.level)}`, {
      body, schema: ApplicantSchema, retrySafe: true,
    });
    return { providerReference: res.id, updatedAt: res.createdAt, ...mapSumsubReview(res.review) };
  }

  async getVerification(providerReference: string): Promise<KycUpdate> {
    const res = await this.http.request('GET', `/sumsub/resources/applicants/${encodeURIComponent(providerReference)}/status`, {
      schema: StatusSchema, retrySafe: true,
    });
    return { providerReference, updatedAt: new Date().toISOString(), ...mapSumsubReview(res) };
  }

  verifyWebhook(raw: RawWebhook): boolean {
    return verifyHmacSha256Hex(this.cfg.webhookSecret, raw.body, raw.headers['x-payload-digest']);
  }

  extractWebhookMeta(raw: RawWebhook): WebhookMeta {
    const w = parseJsonBody(this.id, raw.body, WebhookSchema);
    return { providerReference: w.applicantId, externalEventId: w.correlationId, occurredAt: new Date(w.createdAtMs).toISOString() };
  }

  toCanonicalEvent(raw: RawWebhook, ctx: KycEventContext) {
    const w = parseJsonBody(this.id, raw.body, WebhookSchema);
    if (w.applicantId !== ctx.verification.provider_reference) {
      throw new WebhookParseError(this.id, `webhook applicant ${w.applicantId} does not match record`);
    }
    const meta = this.extractWebhookMeta(raw);
    const update: KycUpdate = { providerReference: w.applicantId, updatedAt: meta.occurredAt, ...mapSumsubReview(w) };
    return buildKycEvent(this.id, ctx, update, meta);
  }
}

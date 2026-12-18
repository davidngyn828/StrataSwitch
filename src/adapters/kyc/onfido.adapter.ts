import { z } from 'zod';
import type { InitiateVerificationRequest } from '../../canonical/index.js';
import type { KycCapabilities } from '../capabilities.js';
import { ProviderError, WebhookParseError } from '../errors.js';
import { buildKycEvent, parseJsonBody } from '../events.js';
import { VendorHttpClient } from '../http.js';
import type { IKycProvider, KycEventContext, KycUpdate, RawWebhook, WebhookMeta } from '../interfaces.js';
import { verifyHmacSha256Hex } from '../signing.js';
import { toAlpha3 } from './countries.js';

export interface OnfidoAdapterConfig {
  baseUrl: string;
  apiToken: string;
  webhookSecret: string;
  timeoutMs?: number;
  fetchImpl?: typeof fetch;
}

const CheckStatusSchema = z.enum(['in_progress', 'awaiting_applicant', 'complete', 'withdrawn']);
const CheckResultSchema = z.enum(['clear', 'consider', 'unidentified']).nullable().optional();

const ApplicantSchema = z.object({ id: z.string(), created_at: z.string() });
const CheckSchema = z.object({
  id: z.string(),
  applicant_id: z.string(),
  status: CheckStatusSchema,
  result: CheckResultSchema,
  created_at: z.string(),
});

/** Onfido sends no event id; the gateway dedups on a payload hash. */
const WebhookSchema = z.object({
  payload: z.object({
    resource_type: z.literal('check'),
    action: z.string(),
    object: z.object({
      id: z.string(),
      status: CheckStatusSchema,
      result: CheckResultSchema,
      completed_at_iso8601: z.string().datetime({ offset: true }),
    }),
  }),
});

/** Onfido vocabulary → canonical. */
export function mapOnfidoCheck(check: { status: z.infer<typeof CheckStatusSchema>; result?: z.infer<typeof CheckResultSchema> }, justCreated = false):
  Pick<KycUpdate, 'status' | 'rejectionReasons' | 'requiredActions'> {
  const base = { rejectionReasons: [], requiredActions: [] };
  switch (check.status) {
    case 'in_progress':
      return { status: justCreated ? 'PENDING' : 'IN_REVIEW', ...base };
    case 'awaiting_applicant':
      return { status: 'ACTION_REQUIRED', rejectionReasons: [], requiredActions: ['COMPLETE_APPLICANT_FLOW'] };
    case 'withdrawn':
      return { status: 'REJECTED', rejectionReasons: ['OTHER'], requiredActions: [] };
    case 'complete':
      if (check.result === 'clear') return { status: 'APPROVED', ...base };
      if (check.result === 'unidentified') return { status: 'ACTION_REQUIRED', rejectionReasons: [], requiredActions: ['RESUBMIT_DOCUMENTS'] };
      return { status: 'IN_REVIEW', ...base }; // 'consider' = manual review needed, not a rejection
  }
}

export class OnfidoAdapter implements IKycProvider {
  readonly id = 'onfido';
  readonly kind = 'KYC' as const;
  readonly capabilities: KycCapabilities = {
    maxRateLimitPerSec: 5,
    supportedCountries: ['AT', 'BE', 'DE', 'ES', 'FR', 'GB', 'IE', 'IT', 'NL', 'PT', 'US'],
    subjectTypes: ['INDIVIDUAL'],
    documents: ['PASSPORT', 'NATIONAL_ID', 'DRIVING_LICENSE', 'RESIDENCE_PERMIT', 'SELFIE'],
  };
  private readonly http: VendorHttpClient;

  constructor(private readonly cfg: OnfidoAdapterConfig) {
    this.http = new VendorHttpClient({
      providerId: this.id,
      baseUrl: cfg.baseUrl,
      timeoutMs: cfg.timeoutMs,
      fetchImpl: cfg.fetchImpl,
      headers: { authorization: `Token token=${cfg.apiToken}` },
    });
  }

  /** Two calls (applicant → check). A failure between them leaves an orphan applicant: harmless. */
  async initiateVerification(req: InitiateVerificationRequest): Promise<KycUpdate> {
    const a = req.applicant;
    if (a.subject_type !== 'INDIVIDUAL') {
      throw new ProviderError({ providerId: this.id, kind: 'REJECTED', preExecution: true, message: 'onfido adapter supports INDIVIDUAL only' }); // router filters by capability first
    }
    const applicant = await this.http.request('POST', '/onfido/v3.6/applicants', {
      body: { first_name: a.first_name, last_name: a.last_name, email: a.email, dob: a.date_of_birth, address: { country: toAlpha3(a.country) } },
      schema: ApplicantSchema, retrySafe: true,
    });
    const check = await this.http.request('POST', '/onfido/v3.6/checks', {
      body: { applicant_id: applicant.id, report_names: req.required_documents.length ? ['document', 'facial_similarity_photo'] : ['document'] },
      schema: CheckSchema, retrySafe: true,
    });
    return { providerReference: check.id, updatedAt: check.created_at, ...mapOnfidoCheck(check, true) };
  }

  async getVerification(providerReference: string): Promise<KycUpdate> {
    const check = await this.http.request('GET', `/onfido/v3.6/checks/${encodeURIComponent(providerReference)}`, {
      schema: CheckSchema, retrySafe: true,
    });
    return { providerReference, updatedAt: new Date().toISOString(), ...mapOnfidoCheck(check) };
  }

  verifyWebhook(raw: RawWebhook): boolean {
    return verifyHmacSha256Hex(this.cfg.webhookSecret, raw.body, raw.headers['x-sha2-signature']);
  }

  extractWebhookMeta(raw: RawWebhook): WebhookMeta {
    const o = parseJsonBody(this.id, raw.body, WebhookSchema).payload.object;
    return { providerReference: o.id, occurredAt: o.completed_at_iso8601 };
  }

  toCanonicalEvent(raw: RawWebhook, ctx: KycEventContext) {
    const o = parseJsonBody(this.id, raw.body, WebhookSchema).payload.object;
    if (o.id !== ctx.verification.provider_reference) {
      throw new WebhookParseError(this.id, `webhook check ${o.id} does not match record`);
    }
    const meta = this.extractWebhookMeta(raw);
    const update: KycUpdate = { providerReference: o.id, updatedAt: meta.occurredAt, ...mapOnfidoCheck(o) };
    return buildKycEvent(this.id, ctx, update, meta);
  }
}

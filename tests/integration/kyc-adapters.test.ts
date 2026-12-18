import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { OnfidoAdapter, ProviderError, SumsubAdapter, WebhookParseError, type RawWebhook } from '../../src/adapters/index.js';
import { CanonicalEventSchema, InitiateVerificationRequestSchema } from '../../src/canonical/index.js';
import { baselineVerification, closedPortUrl, startSandbox, startWebhookSink, type Sandbox, type WebhookSink } from '../helpers/harness.js';

let sb: Sandbox;
let sink: WebhookSink;
let sumsub: SumsubAdapter;
let onfido: OnfidoAdapter;

const request = (userId = 'user-1', country = 'DE') =>
  InitiateVerificationRequestSchema.parse({
    idempotency_key: 'kyc-0001-abcd',
    applicant: { external_user_id: userId, subject_type: 'INDIVIDUAL', first_name: 'Ada', last_name: 'Lovelace', date_of_birth: '1990-01-01', country },
  });

const expectProviderError = async (p: Promise<unknown>) => {
  const err = await p.then(() => null, (e: unknown) => e);
  expect(err).toBeInstanceOf(ProviderError);
  return err as ProviderError;
};

beforeAll(async () => {
  sb = await startSandbox();
  sink = await startWebhookSink();
  sumsub = new SumsubAdapter({ baseUrl: sb.baseUrl, appToken: 't', webhookSecret: sb.secrets.sumsubWebhookSecret, timeoutMs: 400 });
  onfido = new OnfidoAdapter({ baseUrl: sb.baseUrl, apiToken: 't', webhookSecret: sb.secrets.onfidoWebhookSecret, timeoutMs: 400 });
});
afterAll(async () => {
  await sb.close();
  await sink.close();
});
beforeEach(() => {
  sb.chaos.reset();
  for (const v of Object.values(sb.vendors)) v.reset();
  sink.received.length = 0;
});

describe('Sumsub adapter', () => {
  it('creates an applicant and maps init → PENDING', async () => {
    const u = await sumsub.initiateVerification(request());
    expect(u.status).toBe('PENDING');
    expect(u.providerReference).toMatch(/^sbx_/);
  });

  it('is idempotent per user+level on the vendor side', async () => {
    const a = await sumsub.initiateVerification(request());
    const b = await sumsub.initiateVerification(request());
    expect(b.providerReference).toBe(a.providerReference);
    expect(sb.vendors.sumsub!.createdCount()).toBe(1);
  });

  it.each([
    [{ reviewStatus: 'pending' }, 'IN_REVIEW'],
    [{ reviewStatus: 'completed', reviewResult: { reviewAnswer: 'GREEN' } }, 'APPROVED'],
    [{ reviewStatus: 'completed', reviewResult: { reviewAnswer: 'RED', reviewRejectType: 'RETRY', rejectLabels: ['BAD_PHOTO'] } }, 'ACTION_REQUIRED'],
    [{ reviewStatus: 'completed', reviewResult: { reviewAnswer: 'RED', reviewRejectType: 'FINAL', rejectLabels: ['FORGERY', 'WEIRD'] } }, 'REJECTED'],
  ])('webhook %j → canonical %s', async (state, expected) => {
    const { providerReference } = await sumsub.initiateVerification(request());
    await sb.vendors.sumsub!.emitWebhook({ callbackUrl: sink.url, reference: providerReference, state, copies: 1 });
    const raw = sink.received[0]!;

    expect(sumsub.verifyWebhook(raw)).toBe(true);
    const ev = sumsub.toCanonicalEvent(raw, { eventId: crypto.randomUUID(), receivedAt: new Date().toISOString(), verification: baselineVerification('sumsub', providerReference) });
    expect(CanonicalEventSchema.safeParse(ev).success).toBe(true);
    expect(ev.payload.status).toBe(expected);
    if (expected === 'REJECTED') expect(ev.payload.rejection_reasons).toEqual(['DOCUMENT_FORGED', 'OTHER']);
    if (expected === 'ACTION_REQUIRED') expect(ev.payload.required_actions).toEqual(['BAD_PHOTO']);
  });

  it('rejects tampered bodies and missing signatures', async () => {
    const { providerReference } = await sumsub.initiateVerification(request());
    await sb.vendors.sumsub!.emitWebhook({ callbackUrl: sink.url, reference: providerReference, state: { reviewStatus: 'pending' }, copies: 1 });
    const raw = sink.received[0]!;
    expect(sumsub.verifyWebhook({ ...raw, body: raw.body.replace('pending', 'completed') })).toBe(false);
    expect(sumsub.verifyWebhook({ ...raw, headers: {} })).toBe(false);
  });

  it('exposes a stable event id so duplicate deliveries dedup', async () => {
    const { providerReference } = await sumsub.initiateVerification(request());
    await sb.vendors.sumsub!.emitWebhook({ callbackUrl: sink.url, reference: providerReference, state: { reviewStatus: 'pending' }, copies: 5 });
    expect(sink.received).toHaveLength(5);
    const metas = sink.received.map((r) => sumsub.extractWebhookMeta(r));
    expect(new Set(metas.map((m) => m.externalEventId)).size).toBe(1);
    expect(new Set(sink.received.map((r) => r.body)).size).toBe(1);
  });

  it('turns garbage and mismatched references into WebhookParseError', async () => {
    expect(() => sumsub.extractWebhookMeta({ body: 'not json', headers: {} })).toThrow(WebhookParseError);
    expect(() => sumsub.extractWebhookMeta({ body: '{"hello":1}', headers: {} })).toThrow(WebhookParseError);
    const { providerReference } = await sumsub.initiateVerification(request());
    await sb.vendors.sumsub!.emitWebhook({ callbackUrl: sink.url, reference: providerReference, state: { reviewStatus: 'pending' }, copies: 1 });
    expect(() => sumsub.toCanonicalEvent(sink.received[0]!, { eventId: crypto.randomUUID(), receivedAt: new Date().toISOString(), verification: baselineVerification('sumsub', 'someone-else') })).toThrow(WebhookParseError);
  });

  it('getVerification reflects vendor state', async () => {
    const { providerReference } = await sumsub.initiateVerification(request());
    await sb.vendors.sumsub!.emitWebhook({ callbackUrl: sink.url, reference: providerReference, state: { reviewStatus: 'completed', reviewResult: { reviewAnswer: 'GREEN' } }, copies: 1 });
    expect((await sumsub.getVerification(providerReference)).status).toBe('APPROVED');
  });
});

describe('Onfido adapter', () => {
  it('runs applicant → check and returns PENDING', async () => {
    const u = await onfido.initiateVerification(request('u2', 'US'));
    expect(u.status).toBe('PENDING');
    expect(sb.vendors.onfido!.createdCount()).toBe(1);
  });

  it.each([
    [{ status: 'in_progress' }, 'IN_REVIEW'],
    [{ status: 'complete', result: 'clear' }, 'APPROVED'],
    [{ status: 'complete', result: 'consider' }, 'IN_REVIEW'],
    [{ status: 'complete', result: 'unidentified' }, 'ACTION_REQUIRED'],
    [{ status: 'awaiting_applicant' }, 'ACTION_REQUIRED'],
    [{ status: 'withdrawn' }, 'REJECTED'],
  ])('webhook %j → canonical %s', async (state, expected) => {
    const { providerReference } = await onfido.initiateVerification(request('u2', 'US'));
    await sb.vendors.onfido!.emitWebhook({ callbackUrl: sink.url, reference: providerReference, state, copies: 1 });
    const raw = sink.received[0]!;
    expect(onfido.verifyWebhook(raw)).toBe(true);
    const ev = onfido.toCanonicalEvent(raw, { eventId: crypto.randomUUID(), receivedAt: new Date().toISOString(), verification: baselineVerification('onfido', providerReference, 'u2') });
    expect(ev.payload.status).toBe(expected);
  });

  it('has no vendor event id: gateway must fall back to a payload hash, duplicates are byte-identical', async () => {
    const { providerReference } = await onfido.initiateVerification(request('u2', 'US'));
    await sb.vendors.onfido!.emitWebhook({ callbackUrl: sink.url, reference: providerReference, state: { status: 'complete', result: 'clear' }, copies: 3 });
    expect(onfido.extractWebhookMeta(sink.received[0]!).externalEventId).toBeUndefined();
    expect(new Set(sink.received.map((r: RawWebhook) => r.body)).size).toBe(1);
  });

  it('refuses a business applicant without calling the vendor', async () => {
    const biz = InitiateVerificationRequestSchema.parse({ idempotency_key: 'kyc-0009-abcd', applicant: { external_user_id: 'b', subject_type: 'BUSINESS', company_name: 'Acme', country: 'DE' } });
    const err = await expectProviderError(onfido.initiateVerification(biz));
    expect(err.kind).toBe('REJECTED');
    expect(sb.chaos.stats('onfido').received).toBe(0);
  });
});

describe('failure classification (KYC is retry-safe)', () => {
  it('503 → UNAVAILABLE, pre-execution, fallback-safe', async () => {
    sb.chaos.configure('sumsub', { down: true });
    const err = await expectProviderError(sumsub.initiateVerification(request()));
    expect(err).toMatchObject({ kind: 'UNAVAILABLE', preExecution: true, safeToFallback: true, isHealthFailure: true });
  });

  it('429 → RATE_LIMITED with retry-after', async () => {
    sb.chaos.configure('sumsub', { rateLimitPerSec: 1 });
    await sumsub.initiateVerification(request('a'));
    const err = await expectProviderError(sumsub.initiateVerification(request('b')));
    expect(err).toMatchObject({ kind: 'RATE_LIMITED', retryAfterMs: 1000, safeToFallback: true });
  });

  it('500 → SERVER_ERROR: not pre-execution but still fallback-safe for KYC', async () => {
    sb.chaos.configure('sumsub', { failNext: 1 });
    const err = await expectProviderError(sumsub.initiateVerification(request()));
    expect(err).toMatchObject({ kind: 'SERVER_ERROR', preExecution: false, safeToFallback: true });
  });

  it('latency beyond the timeout → TIMEOUT', async () => {
    sb.chaos.configure('sumsub', { latencyMs: 1200 });
    const err = await expectProviderError(sumsub.initiateVerification(request()));
    expect(err).toMatchObject({ kind: 'TIMEOUT', preExecution: false, safeToFallback: true });
  });

  it('vendor 4xx is REJECTED and not a health failure', async () => {
    const bad = { ...request(), applicant: { ...request().applicant, external_user_id: '' } };
    const err = await expectProviderError(sumsub.initiateVerification(bad));
    expect(err).toMatchObject({ kind: 'REJECTED', safeToFallback: false, isHealthFailure: false });
  });

  it('connection refused → NETWORK, pre-execution', async () => {
    const dead = new SumsubAdapter({ baseUrl: await closedPortUrl(), appToken: 't', webhookSecret: 's', timeoutMs: 400 });
    const err = await expectProviderError(dead.initiateVerification(request()));
    expect(err).toMatchObject({ kind: 'NETWORK', preExecution: true });
  });
});

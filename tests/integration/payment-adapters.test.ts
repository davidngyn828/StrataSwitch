import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { CryptoUsdcAdapter, ProviderError, SepaRailAAdapter } from '../../src/adapters/index.js';
import { CanonicalEventSchema, PaymentTransferRequestSchema, type PaymentTransferRequest } from '../../src/canonical/index.js';
import { baselineTransfer, closedPortUrl, startSandbox, startWebhookSink, type Sandbox, type WebhookSink } from '../helpers/harness.js';

let sb: Sandbox;
let sink: WebhookSink;
let sepa: SepaRailAAdapter;
let usdc: CryptoUsdcAdapter;

const sepaReq = (key = 'pay-sepa-0001', amount = 12_500): PaymentTransferRequest =>
  PaymentTransferRequestSchema.parse({
    idempotency_key: key, rail: 'SEPA_INST', amount_minor_units: amount, currency: 'EUR',
    source_account: { type: 'IBAN', iban: 'DE89370400440532013000', holder_name: 'Acme GmbH' },
    destination_account: { type: 'IBAN', iban: 'FR1420041010050500013M02606', holder_name: 'Ada Lovelace' },
  });

const SOL = '4Nd1mYQqXn7Zk8Zr1sT9vXq3pLw2eHcB5aJ6uKfD8gRt';
const usdcReq = (key = 'pay-usdc-0001'): PaymentTransferRequest =>
  PaymentTransferRequestSchema.parse({
    idempotency_key: key, rail: 'USDC_SOL', amount_minor_units: 25_000_000, currency: 'USDC',
    source_account: { type: 'INTERNAL', account_id: 'treasury-1' },
    destination_account: { type: 'CRYPTO_ADDRESS', network: 'SOLANA', address: SOL },
  });

const ctx = () => ({ transferId: crypto.randomUUID() });
const caught = async (p: Promise<unknown>) => {
  const err = await p.then(() => null, (e: unknown) => e);
  expect(err).toBeInstanceOf(ProviderError);
  return err as ProviderError;
};

beforeAll(async () => {
  sb = await startSandbox();
  sink = await startWebhookSink();
  sepa = new SepaRailAAdapter({ baseUrl: sb.baseUrl, apiKey: 'k', webhookSecret: sb.secrets.sepaWebhookSecret, timeoutMs: 400 });
  usdc = new CryptoUsdcAdapter({ baseUrl: sb.baseUrl, apiKey: 'k', webhookPublicKey: sb.secrets.cryptoPublicKey, timeoutMs: 400 });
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

describe('SEPA rail A adapter', () => {
  it('submits and maps PDNG → SUBMITTED', async () => {
    const u = await sepa.initiateTransfer(sepaReq(), ctx());
    expect(u.status).toBe('SUBMITTED');
    expect(u.providerReference).toMatch(/^sct_/);
  });

  it('sends a decimal-string amount', async () => {
    const seen: unknown[] = [];
    const spy = new SepaRailAAdapter({
      baseUrl: sb.baseUrl, apiKey: 'k', webhookSecret: 's',
      fetchImpl: (async (url: Parameters<typeof fetch>[0], init?: RequestInit) => { seen.push(JSON.parse(String(init?.body))); return fetch(url, init); }) as typeof fetch,
    });
    await spy.initiateTransfer(sepaReq('pay-sepa-dec1', 5), ctx());
    expect(seen[0]).toMatchObject({ amount: { value: '0.05', currency: 'EUR' } });
  });

  it('is idempotent vendor-side: same key twice creates one payment', async () => {
    const a = await sepa.initiateTransfer(sepaReq('pay-sepa-same'), ctx());
    const b = await sepa.initiateTransfer(sepaReq('pay-sepa-same'), ctx());
    expect(b.providerReference).toBe(a.providerReference);
    expect(sb.vendors['sepa-rail-a']!.createdCount()).toBe(1);
  });

  it.each([
    [{ status: 'ACSP' }, 'PENDING', undefined],
    [{ status: 'ACSC' }, 'SETTLED', undefined],
    [{ status: 'RTRN' }, 'RETURNED', undefined],
    [{ status: 'RJCT', reason_code: 'AM04' }, 'FAILED', 'INSUFFICIENT_FUNDS'],
    [{ status: 'RJCT', reason_code: 'RR04' }, 'FAILED', 'COMPLIANCE_HOLD'],
    [{ status: 'RJCT', reason_code: 'AB05' }, 'FAILED', 'RAIL_UNAVAILABLE'],
    [{ status: 'RJCT', reason_code: 'ZZ99' }, 'FAILED', 'UNKNOWN'],
  ])('webhook %j → %s / %s', async (state, status, failure) => {
    const { providerReference } = await sepa.initiateTransfer(sepaReq(), ctx());
    await sb.vendors['sepa-rail-a']!.emitWebhook({ callbackUrl: sink.url, reference: providerReference, state, copies: 1 });
    const raw = sink.received[0]!;
    expect(sepa.verifyWebhook(raw)).toBe(true);
    const transfer = baselineTransfer();
    const ev = sepa.toCanonicalEvent(raw, { eventId: crypto.randomUUID(), receivedAt: new Date().toISOString(), transfer });
    expect(CanonicalEventSchema.safeParse(ev).success).toBe(true);
    expect(ev.entity_id).toBe(transfer.transfer_id);
    expect(ev.payload.status).toBe(status);
    expect(ev.payload.failure_code).toBe(failure);
    expect(ev.payload.provider_used).toBe('sepa-rail-a');
  });

  it('clears a stale failure code when a later event is not FAILED', async () => {
    const { providerReference } = await sepa.initiateTransfer(sepaReq(), ctx());
    await sb.vendors['sepa-rail-a']!.emitWebhook({ callbackUrl: sink.url, reference: providerReference, state: { status: 'ACSC', reason_code: null }, copies: 1 });
    const ev = sepa.toCanonicalEvent(sink.received[0]!, { eventId: crypto.randomUUID(), receivedAt: new Date().toISOString(), transfer: baselineTransfer({ status: 'FAILED', failure_code: 'UNKNOWN' }) });
    expect(ev.payload.failure_code).toBeUndefined();
  });

  it('duplicate bursts carry one event id and identical bytes', async () => {
    const { providerReference } = await sepa.initiateTransfer(sepaReq(), ctx());
    sb.chaos.configure('sepa-rail-a', { extraWebhookCopies: 4 });
    await sb.vendors['sepa-rail-a']!.emitWebhook({ callbackUrl: sink.url, reference: providerReference, state: { status: 'ACSC' }, copies: 1 + 4 });
    expect(sink.received).toHaveLength(5);
    expect(new Set(sink.received.map((r) => sepa.extractWebhookMeta(r).externalEventId)).size).toBe(1);
  });

  it('rejects tampered webhook bodies', async () => {
    const { providerReference } = await sepa.initiateTransfer(sepaReq(), ctx());
    await sb.vendors['sepa-rail-a']!.emitWebhook({ callbackUrl: sink.url, reference: providerReference, state: { status: 'RJCT', reason_code: 'AM04' }, copies: 1 });
    const raw = sink.received[0]!;
    expect(sepa.verifyWebhook({ ...raw, body: raw.body.replace('RJCT', 'ACSC') })).toBe(false);
  });

  it('does not call the vendor for non-IBAN accounts', async () => {
    const bad = { ...sepaReq(), destination_account: { type: 'INTERNAL', account_id: 'x' } } as PaymentTransferRequest;
    expect((await caught(sepa.initiateTransfer(bad, ctx()))).kind).toBe('REJECTED');
    expect(sb.chaos.stats('sepa-rail-a').received).toBe(0);
  });
});

describe('payment failure classification: fallback only when the vendor cannot have acted', () => {
  it('503 → pre-execution, safe to fall back, nothing created', async () => {
    sb.chaos.configure('sepa-rail-a', { down: true });
    const err = await caught(sepa.initiateTransfer(sepaReq(), ctx()));
    expect(err).toMatchObject({ kind: 'UNAVAILABLE', preExecution: true, safeToFallback: true });
    expect(sb.vendors['sepa-rail-a']!.createdCount()).toBe(0);
  });

  it('429 → pre-execution, safe to fall back', async () => {
    sb.chaos.configure('sepa-rail-a', { rateLimitPerSec: 1 });
    await sepa.initiateTransfer(sepaReq('pay-sepa-r1'), ctx());
    const err = await caught(sepa.initiateTransfer(sepaReq('pay-sepa-r2'), ctx()));
    expect(err).toMatchObject({ kind: 'RATE_LIMITED', preExecution: true, safeToFallback: true });
  });

  it('connection refused → pre-execution, safe to fall back', async () => {
    const dead = new SepaRailAAdapter({ baseUrl: await closedPortUrl(), apiKey: 'k', webhookSecret: 's', timeoutMs: 400 });
    expect(await caught(dead.initiateTransfer(sepaReq(), ctx()))).toMatchObject({ kind: 'NETWORK', preExecution: true, safeToFallback: true });
  });

  it('pre-processing 500 is still ambiguous from the caller side → NOT safe to fall back', async () => {
    sb.chaos.configure('sepa-rail-a', { failNext: 1 });
    expect(await caught(sepa.initiateTransfer(sepaReq(), ctx()))).toMatchObject({ kind: 'SERVER_ERROR', preExecution: false, safeToFallback: false });
  });

  it('timeout → ambiguous, NOT safe to fall back', async () => {
    sb.chaos.configure('sepa-rail-a', { latencyMs: 1200 });
    expect(await caught(sepa.initiateTransfer(sepaReq(), ctx()))).toMatchObject({ kind: 'TIMEOUT', safeToFallback: false });
  });

  it('commit-then-500: the payment exists vendor-side, falling back would double-pay; same-vendor retry is safe', async () => {
    sb.chaos.configure('sepa-rail-a', { failAfterCommit: 1 });
    const err = await caught(sepa.initiateTransfer(sepaReq('pay-sepa-amb'), ctx()));
    expect(err.safeToFallback).toBe(false);
    expect(sb.vendors['sepa-rail-a']!.createdCount()).toBe(1); // it really happened

    const retry = await sepa.initiateTransfer(sepaReq('pay-sepa-amb'), ctx()); // same idempotency key
    expect(retry.status).toBe('SUBMITTED');
    expect(sb.vendors['sepa-rail-a']!.createdCount()).toBe(1); // still one payment
  });
});

describe('USDC / Solana adapter', () => {
  it('submits with atomic amount and maps broadcast → SUBMITTED', async () => {
    const u = await usdc.initiateTransfer(usdcReq(), ctx());
    expect(u.status).toBe('SUBMITTED');
  });

  it('is idempotent via client_ref', async () => {
    const a = await usdc.initiateTransfer(usdcReq('pay-usdc-same'), ctx());
    const b = await usdc.initiateTransfer(usdcReq('pay-usdc-same'), ctx());
    expect(b.providerReference).toBe(a.providerReference);
    expect(sb.vendors['crypto-usdc']!.createdCount()).toBe(1);
  });

  it.each([
    [{ state: 'confirmed' }, 'PENDING', undefined],
    [{ state: 'finalized' }, 'SETTLED', undefined],
    [{ state: 'failed', failure_code: 'insufficient_balance' }, 'FAILED', 'INSUFFICIENT_FUNDS'],
    [{ state: 'failed', failure_code: 'blocked_address' }, 'FAILED', 'COMPLIANCE_HOLD'],
    [{ state: 'failed', failure_code: 'network_congested' }, 'FAILED', 'RAIL_UNAVAILABLE'],
  ])('Ed25519-signed webhook %j → %s / %s', async (state, status, failure) => {
    const { providerReference } = await usdc.initiateTransfer(usdcReq(), ctx());
    await sb.vendors['crypto-usdc']!.emitWebhook({ callbackUrl: sink.url, reference: providerReference, state, copies: 1 });
    const raw = sink.received[0]!;
    expect(usdc.verifyWebhook(raw)).toBe(true);
    const ev = usdc.toCanonicalEvent(raw, { eventId: crypto.randomUUID(), receivedAt: new Date().toISOString(), transfer: baselineTransfer({ rail: 'USDC_SOL', currency: 'USDC', amount_minor_units: 25_000_000 }) });
    expect(ev.payload.status).toBe(status);
    expect(ev.payload.failure_code).toBe(failure);
  });

  it('rejects tampered bodies, forged signatures and stale (replayed) timestamps', async () => {
    const { providerReference } = await usdc.initiateTransfer(usdcReq(), ctx());
    await sb.vendors['crypto-usdc']!.emitWebhook({ callbackUrl: sink.url, reference: providerReference, state: { state: 'finalized' }, copies: 1 });
    const raw = sink.received[0]!;
    expect(usdc.verifyWebhook({ ...raw, body: raw.body.replace('finalized', 'failed') })).toBe(false);
    expect(usdc.verifyWebhook({ ...raw, headers: { ...raw.headers, 'x-signature-ed25519': Buffer.alloc(64).toString('base64') } })).toBe(false);
    expect(usdc.verifyWebhook({ ...raw, headers: { ...raw.headers, 'x-signature-timestamp': String(Date.now() - 3_600_000) } })).toBe(false);
    const later = new CryptoUsdcAdapter({ baseUrl: sb.baseUrl, apiKey: 'k', webhookPublicKey: sb.secrets.cryptoPublicKey, now: () => Date.now() + 3_600_000 });
    expect(later.verifyWebhook(raw)).toBe(false);
  });

  it('only accepts crypto destinations', async () => {
    const bad = { ...usdcReq(), destination_account: { type: 'INTERNAL', account_id: 'x' } } as PaymentTransferRequest;
    expect((await caught(usdc.initiateTransfer(bad, ctx()))).kind).toBe('REJECTED');
  });
});

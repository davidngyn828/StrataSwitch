import { eq } from 'drizzle-orm';
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import { hmacSha256Hex } from '../../src/adapters/signing.js';
import { CanonicalEventSchema, PaymentTransferRequestSchema } from '../../src/canonical/index.js';
import { outboxEvents, transactions, webhookAuditLogs } from '../../src/db/schema.js';
import { RetryLaterError } from '../../src/messaging/index.js';
import { baselineTransfer } from '../helpers/harness.js';
import { redisAvailable, startTestRedis, type TestRedis } from '../helpers/redis.js';
import { buildStack, kycBody, newKey, paymentBody, type Stack } from '../helpers/stack.js';

let tr: TestRedis | null;
let s: Stack;
beforeAll(async () => {
  tr = await startTestRedis();
  if (tr) s = await buildStack(tr.url);
});
afterAll(async () => {
  await s?.close();
  await tr?.stop();
});

const A = 'sepa-rail-a';
const iso = (offsetSec: number) => new Date(Date.UTC(2030, 0, 1, 0, 0, offsetSec)).toISOString();
const audits = () => s.db.select().from(webhookAuditLogs);
const outbox = async (topic: string) => (await s.db.select().from(outboxEvents)).filter((r) => r.topic === topic);
const txn = async (id: string) => (await s.db.select().from(transactions).where(eq(transactions.id, id)))[0]!;
const paymentEvents = () => s.coreEvents('core.events.payment') as Array<{ event_type: string; payload: { status: string; failure_code?: string } }>;

/** POST a signed SEPA webhook body straight at the gateway (no sandbox). */
const sepaBody = (over: { event_id?: string; ref?: string; status?: string; occurred_at?: string } = {}) =>
  JSON.stringify({ event_id: over.event_id ?? 'evt-1', type: 'payment.status', occurred_at: over.occurred_at ?? iso(1), data: { id: over.ref ?? 'sct_x', status: over.status ?? 'ACSC' } });
const post = (provider: string, body: string, headers: Record<string, string> = {}) =>
  s.app.inject({ method: 'POST', url: `/webhooks/inbound/${provider}`, payload: body, headers: { 'content-type': 'application/json', ...headers } });
const signedSepa = (body: string, secret = s.sandbox.secrets.sepaWebhookSecret) => ({ 'x-sepa-signature': hmacSha256Hex(secret, body) });

async function submitAndSend(over: Record<string, unknown> = {}) {
  const res = await s.intake.submitPayment(newKey('pay'), paymentBody(over));
  const id = (res.body as { transfer_id: string }).transfer_id;
  await s.deliver();
  const t = await txn(id);
  expect(t.status).toBe('SUBMITTED');
  return { id, ref: t.providerReference!, provider: t.providerUsed! };
}

/** Pretend our own post-call commit already happened for a vendor resource created out of band. */
async function linkTransaction(provider: string, ref: string) {
  const res = await s.intake.submitPayment(newKey('pay'), paymentBody());
  const id = (res.body as { transfer_id: string }).transfer_id;
  await s.db.update(transactions).set({ status: 'SUBMITTED', providerUsed: provider, providerReference: ref, state: baselineTransfer({ transfer_id: id, status: 'SUBMITTED', provider_used: provider, provider_reference: ref }) }).where(eq(transactions.id, id));
  return id;
}

describe.skipIf(!redisAvailable)('webhook gateway', () => {
  beforeEach(async () => {
    await s.reset();
    await s.seed();
  });

  it('verifies, archives the raw bytes, stages the raw event, and answers 202 fast', async () => {
    const body = sepaBody();
    const t0 = performance.now();
    const res = await post(A, body, { ...signedSepa(body), authorization: 'Bearer secret-token' });
    const ms = performance.now() - t0;
    expect(res.statusCode).toBe(202);
    expect(res.json()).toMatchObject({ status: 'accepted' });
    expect(ms).toBeLessThan(250); // spec: <50ms on real infra; generous here for in-process WASM Postgres

    const [row] = await audits();
    expect(row).toMatchObject({ providerId: A, signatureValid: true, status: 'RECEIVED', rawBody: body, dedupKey: 'evt:evt-1', externalEventId: 'evt-1', duplicateCount: 0 });
    expect(row!.headers).not.toHaveProperty('authorization'); // credentials are never archived
    expect(row!.headers).toHaveProperty('x-sepa-signature');

    const raw = await outbox('webhooks.raw.sepa-rail-a');
    expect(raw).toHaveLength(1);
    expect(raw[0]).toMatchObject({ partitionKey: 'sct_x', payload: { audit_log_id: row!.id, provider_id: A, body } });
  });

  it('rejects forged signatures with 401, archives them, and a forgery cannot block the genuine event', async () => {
    const body = sepaBody();
    const forged = await post(A, body, signedSepa(body, 'attacker-secret'));
    expect(forged.statusCode).toBe(401);
    expect((await post(A, body)).statusCode).toBe(401); // missing signature
    const rows = await audits();
    expect(rows).toHaveLength(2);
    expect(rows.every((r) => !r.signatureValid && r.status === 'REJECTED')).toBe(true);
    expect(await outbox('webhooks.raw.sepa-rail-a')).toHaveLength(0);

    expect((await post(A, body, signedSepa(body))).statusCode).toBe(202); // genuine one still accepted
  });

  it('404s unknown providers and 401s empty bodies', async () => {
    expect((await post('nope', '{}')).statusCode).toBe(404);
    expect((await s.app.inject({ method: 'POST', url: `/webhooks/inbound/${A}` })).statusCode).toBe(401);
  });

  it('five parallel deliveries of one event: one accepted, four duplicates, one archive row, one staged message', async () => {
    const { statuses } = await s.emit(A, (await submitAndSend()).ref, { status: 'ACSC' }, { copies: 5, eventId: 'evt-dup' });
    expect([...statuses].sort()).toEqual([200, 200, 200, 200, 202]);
    const rows = (await audits()).filter((r) => r.externalEventId === 'evt-dup');
    expect(rows).toHaveLength(1);
    expect(rows[0]!.duplicateCount).toBe(4);
    expect((await outbox('webhooks.raw.sepa-rail-a')).length).toBe(1);
  });

  it('still dedups when Redis has forgotten (database unique index is the backstop)', async () => {
    const body = sepaBody();
    expect((await post(A, body, signedSepa(body))).statusCode).toBe(202);
    await s.redis.flushdb();
    const again = await post(A, body, signedSepa(body));
    expect(again.statusCode).toBe(200);
    expect(again.json().status).toBe('duplicate');
    expect(await audits()).toHaveLength(1);
    expect(await outbox('webhooks.raw.sepa-rail-a')).toHaveLength(1);
  });

  it('keeps ingesting (and deduping via the DB) when Redis is down', async () => {
    const spy = vi.spyOn(s.deduper, 'claim').mockRejectedValue(new Error('redis down'));
    try {
      const body = sepaBody();
      expect((await post(A, body, signedSepa(body))).statusCode).toBe(202);
      expect((await post(A, body, signedSepa(body))).statusCode).toBe(200);
      expect(await audits()).toHaveLength(1);
    } finally {
      spy.mockRestore();
    }
  });

  it('dedups on a payload hash when the vendor sends no event id (Onfido), and distinct payloads are distinct', async () => {
    const onfido = (completed: string) => JSON.stringify({ payload: { resource_type: 'check', action: 'check.completed', object: { id: 'chk-1', status: 'complete', result: 'clear', completed_at_iso8601: completed } } });
    const sign = (b: string) => ({ 'x-sha2-signature': hmacSha256Hex(s.sandbox.secrets.onfidoWebhookSecret, b) });
    const b1 = onfido(iso(1));
    const codes = await Promise.all([1, 2, 3].map(() => post('onfido', b1, sign(b1)).then((r) => r.statusCode)));
    expect([...codes].sort()).toEqual([200, 200, 202]);
    const b2 = onfido(iso(2));
    expect((await post('onfido', b2, sign(b2))).statusCode).toBe(202);
    expect((await audits()).map((r) => r.dedupKey).every((k) => k.startsWith('sha256:'))).toBe(true);
  });

  it('dead-letters a validly signed but unparseable payload at the gate (202, so the vendor stops retrying) exactly once', async () => {
    const body = '{"hello":"world"}';
    const first = await post(A, body, signedSepa(body));
    expect(first.statusCode).toBe(202);
    expect(first.json().status).toBe('dlq');
    expect((await post(A, body, signedSepa(body))).statusCode).toBe(200);
    const rows = await audits();
    expect(rows).toHaveLength(1);
    expect(rows[0]).toMatchObject({ status: 'DLQ' });
    expect(rows[0]!.error).toMatch(/unrecognised webhook payload/);
    expect(await outbox('webhooks.dlq')).toHaveLength(1);
  });

  it('on a database failure answers 500 and releases the claim so the vendor retry is accepted', async () => {
    const spy = vi.spyOn(s.db, 'transaction').mockRejectedValueOnce(new Error('db down'));
    const body = sepaBody();
    try {
      expect((await post(A, body, signedSepa(body))).statusCode).toBe(500);
    } finally {
      spy.mockRestore();
    }
    expect((await post(A, body, signedSepa(body))).statusCode).toBe(202);
    expect(await audits()).toHaveLength(1);
  });

  it('keeps the global JSON parser for the rest of the API (raw body parsing is scoped to webhooks)', async () => {
    const res = await s.app.inject({ method: 'POST', url: '/v1/orchestrate/payments', payload: paymentBody(), headers: { 'x-idempotency-key': newKey() } });
    expect(res.statusCode).toBe(202);
  });
});

describe.skipIf(!redisAvailable)('normalisation pipeline: vendor → gateway → relay → worker → core events', () => {
  beforeEach(async () => {
    await s.reset();
    await s.seed();
  });

  it('applies a SEPA settlement end to end', async () => {
    const { id, ref } = await submitAndSend();
    const { statuses } = await s.emit(A, ref, { status: 'ACSC' }, { occurredAt: iso(10) });
    expect(statuses).toEqual([202]);
    expect(await s.deliverWebhooks()).toEqual([{ outcome: 'APPLIED' }]);

    expect(await txn(id)).toMatchObject({ status: 'COMPLETED', version: 2 });
    const ev = paymentEvents();
    expect(ev.map((e) => `${e.event_type}:${e.payload.status}`)).toEqual(['payment.submitted:SUBMITTED', 'payment.updated:SETTLED']);
    expect(CanonicalEventSchema.safeParse(ev[1]).success).toBe(true);
    expect(ev[1]).toMatchObject({ entity_id: id, provider_id: A, occurred_at: iso(10) });
    expect((await audits())[0]).toMatchObject({ status: 'NORMALIZED', transactionId: id });
  });

  it('five parallel duplicates execute the downstream update exactly once', async () => {
    const { id, ref } = await submitAndSend();
    const { statuses } = await s.emit(A, ref, { status: 'ACSC' }, { copies: 5, occurredAt: iso(10) });
    expect([...statuses].sort()).toEqual([200, 200, 200, 200, 202]);
    const results = await s.deliverWebhooks();
    expect(results).toEqual([{ outcome: 'APPLIED' }]);
    expect(paymentEvents().filter((e) => e.payload.status === 'SETTLED')).toHaveLength(1);
    expect((await txn(id)).version).toBe(2);
  });

  it('even if duplicates slip past dedup, redelivery of the same raw message is a no-op', async () => {
    const { ref } = await submitAndSend();
    await s.emit(A, ref, { status: 'ACSC' }, { occurredAt: iso(10) });
    await s.deliverWebhooks();
    expect(await s.deliverWebhooks(true)).toEqual([{ outcome: 'SKIPPED' }]);
    expect(paymentEvents()).toHaveLength(2);
  });

  it('ignores out-of-order events by vendor timestamp: a late "pending" never regresses a settlement', async () => {
    const { id, ref } = await submitAndSend();
    await s.emit(A, ref, { status: 'ACSC' }, { occurredAt: iso(20), eventId: 'e-settled' });
    await s.emit(A, ref, { status: 'ACSP' }, { occurredAt: iso(10), eventId: 'e-pending' }); // older, arrives later
    const results = await s.deliverWebhooks();
    expect(results.map((r) => r.outcome).sort()).toEqual(['APPLIED', 'IGNORED']);
    expect(await txn(id)).toMatchObject({ status: 'COMPLETED' });
    expect(paymentEvents().map((e) => e.payload.status)).toEqual(['SUBMITTED', 'SETTLED']);
    const ignored = (await audits()).find((a) => a.externalEventId === 'e-pending')!;
    expect(ignored).toMatchObject({ status: 'NORMALIZED' });
    expect(ignored.error).toMatch(/^ignored: /);
  });

  it('enforces terminal states, but allows the one legal reversal SETTLED → RETURNED', async () => {
    const { id, ref } = await submitAndSend();
    await s.emit(A, ref, { status: 'ACSC' }, { occurredAt: iso(10), eventId: 'e1' });
    await s.deliverWebhooks();
    await s.emit(A, ref, { status: 'RJCT', reason_code: 'AM04' }, { occurredAt: iso(20), eventId: 'e2' });
    expect((await s.deliverWebhooks())[0]).toEqual({ outcome: 'IGNORED' });
    expect((await txn(id)).status).toBe('COMPLETED');

    await s.emit(A, ref, { status: 'RTRN', reason_code: null }, { occurredAt: iso(30), eventId: 'e3' });
    expect((await s.deliverWebhooks())[0]).toEqual({ outcome: 'APPLIED' });
    expect(paymentEvents().map((e) => e.payload.status)).toEqual(['SUBMITTED', 'SETTLED', 'RETURNED']);

    await s.emit(A, ref, { status: 'ACSC' }, { occurredAt: iso(40), eventId: 'e4' });
    expect((await s.deliverWebhooks())[0]).toEqual({ outcome: 'IGNORED' }); // RETURNED is final
  });

  it('maps a vendor rejection into a canonical failure code', async () => {
    const { ref } = await submitAndSend();
    await s.emit(A, ref, { status: 'RJCT', reason_code: 'RR04' }, { occurredAt: iso(10) });
    await s.deliverWebhooks();
    expect(paymentEvents().at(-1)).toMatchObject({ event_type: 'payment.updated', payload: { status: 'FAILED', failure_code: 'COMPLIANCE_HOLD' } });
  });

  it('handles a webhook that beats our own commit: retried until the record exists, then applied once', async () => {
    const req = PaymentTransferRequestSchema.parse({ idempotency_key: newKey(), ...paymentBody() });
    const { providerReference } = await s.registry.getPayment(A).initiateTransfer(req, { transferId: crypto.randomUUID() });
    await s.emit(A, providerReference, { status: 'ACSP' }, { occurredAt: iso(5) });

    const first = await s.deliverWebhooks();
    expect(first[0]!.error).toBeInstanceOf(RetryLaterError);
    expect((await audits())[0]).toMatchObject({ status: 'RECEIVED', attempts: 1 });

    const id = await linkTransaction(A, providerReference); // our commit lands
    expect(await s.deliverWebhooks(true)).toEqual([{ outcome: 'APPLIED' }]);
    expect(await txn(id)).toMatchObject({ status: 'PENDING' });
    expect(paymentEvents().map((e) => e.payload.status)).toEqual(['PENDING']);
  });

  describe('dead-letter queue and replay', () => {
    it('dead-letters after maxAttempts, exposes it to operators behind an admin key, and replays it once the cause is fixed', async () => {
      const req = PaymentTransferRequestSchema.parse({ idempotency_key: newKey(), ...paymentBody() });
      const { providerReference } = await s.registry.getPayment(A).initiateTransfer(req, { transferId: crypto.randomUUID() });
      await s.emit(A, providerReference, { status: 'ACSC' }, { occurredAt: iso(5) });

      expect((await s.deliverWebhooks())[0]!.error).toBeInstanceOf(RetryLaterError); // attempt 1
      expect((await s.deliverWebhooks(true))[0]!.error).toBeInstanceOf(RetryLaterError); // attempt 2
      expect(await s.deliverWebhooks(true)).toEqual([{ outcome: 'DLQ' }]); // attempt 3 = maxAttempts
      const [row] = await audits();
      expect(row).toMatchObject({ status: 'DLQ', attempts: 3 });
      expect(row!.error).toMatch(/gave up after 3 attempts: no transaction for/);
      expect(await outbox('webhooks.dlq')).toHaveLength(1);

      // admin API
      expect((await s.app.inject('/admin/dlq')).statusCode).toBe(401);
      expect((await s.app.inject({ url: '/admin/dlq', headers: { 'x-admin-key': 'wrong-key-wrong-key-1' } })).statusCode).toBe(401);
      const list = await s.app.inject({ url: '/admin/dlq', headers: { 'x-admin-key': s.ADMIN_KEY } });
      expect(list.json().entries).toMatchObject([{ id: row!.id, provider_id: A, attempts: 3 }]);

      // fix the cause, then replay
      const id = await linkTransaction(A, providerReference);
      const replay = await s.app.inject({ method: 'POST', url: '/admin/dlq/replay', headers: { 'x-admin-key': s.ADMIN_KEY }, payload: { ids: [row!.id] } });
      expect(replay.json()).toEqual({ replayed: [row!.id], skipped: [] });
      expect((await audits())[0]).toMatchObject({ status: 'RECEIVED', attempts: 0 });

      expect(await s.deliverWebhooks()).toEqual([{ outcome: 'APPLIED' }]);
      expect(await txn(id)).toMatchObject({ status: 'COMPLETED' });
      expect((await audits())[0]).toMatchObject({ status: 'NORMALIZED', transactionId: id });
      expect(paymentEvents().map((e) => e.payload.status)).toEqual(['SETTLED']);

      // replaying again is a no-op: it is no longer dead-lettered
      const again = await s.app.inject({ method: 'POST', url: '/admin/dlq/replay', headers: { 'x-admin-key': s.ADMIN_KEY }, payload: { ids: [row!.id] } });
      expect(again.json()).toEqual({ replayed: [], skipped: [row!.id] });
    });

    it('rejects unbounded or malformed replay requests, and never replays forged webhooks', async () => {
      const h = { 'x-admin-key': s.ADMIN_KEY };
      expect((await s.app.inject({ method: 'POST', url: '/admin/dlq/replay', headers: h, payload: {} })).statusCode).toBe(400);
      expect((await s.app.inject({ method: 'POST', url: '/admin/dlq/replay', headers: h, payload: { ids: ['x'] } })).statusCode).toBe(400);
      const body = sepaBody();
      await post(A, body, signedSepa(body, 'bad')); // archived as REJECTED
      const [rejected] = await audits();
      const res = await s.app.inject({ method: 'POST', url: '/admin/dlq/replay', headers: h, payload: { ids: [rejected!.id] } });
      expect(res.json()).toEqual({ replayed: [], skipped: [rejected!.id] });
    });

    it('a provider referencing the wrong kind of transaction is dead-lettered immediately, with no retries', async () => {
      const kyc = await s.intake.submitKyc(newKey('kyc'), kycBody('DE'));
      await s.deliver();
      const kycRef = (await txn((kyc.body as { verification_id: string }).verification_id)).providerReference!;
      await linkTransaction('sumsub', kycRef); // a PAYMENT row claiming to be Sumsub's applicant
      await s.db.delete(transactions).where(eq(transactions.id, (kyc.body as { verification_id: string }).verification_id));
      await s.emit('sumsub', kycRef, { reviewStatus: 'completed', reviewResult: { reviewAnswer: 'GREEN' } }, { occurredAt: iso(5) });
      expect(await s.deliverWebhooks()).toEqual([{ outcome: 'DLQ' }]);
      expect((await audits())[0]!.error).toMatch(/referenced a PAYMENT transaction/);
    });
  });

  describe('other providers', () => {
    it('KYC: Sumsub approval is applied; a later "pending" cannot un-approve', async () => {
      const res = await s.intake.submitKyc(newKey('kyc'), kycBody('DE', 'user-kyc-1'));
      const id = (res.body as { verification_id: string }).verification_id;
      await s.deliver();
      const ref = (await txn(id)).providerReference!;

      await s.emit('sumsub', ref, { reviewStatus: 'completed', reviewResult: { reviewAnswer: 'GREEN' } }, { occurredAt: iso(10) });
      expect(await s.deliverWebhooks()).toEqual([{ outcome: 'APPLIED' }]);
      await s.emit('sumsub', ref, { reviewStatus: 'pending', reviewResult: undefined }, { occurredAt: iso(20) });
      expect(await s.deliverWebhooks()).toEqual([{ outcome: 'IGNORED' }]);

      expect(await txn(id)).toMatchObject({ status: 'COMPLETED' });
      const kyc = s.coreEvents('core.events.kyc') as Array<{ payload: { status: string }; entity_id: string }>;
      expect(kyc.map((e) => e.payload.status)).toEqual(['PENDING', 'APPROVED']);
      expect(kyc[1]!.entity_id).toBe('user-kyc-1');
    });

    it('KYC: vendor timestamps order events the transition rules cannot (IN_REVIEW vs ACTION_REQUIRED are both legal from each other)', async () => {
      const res = await s.intake.submitKyc(newKey('kyc'), kycBody('DE'));
      const id = (res.body as { verification_id: string }).verification_id;
      await s.deliver();
      const ref = (await txn(id)).providerReference!;
      await s.emit('sumsub', ref, { reviewStatus: 'pending', reviewResult: undefined }, { occurredAt: iso(20) }); // newer: IN_REVIEW
      await s.emit('sumsub', ref, { reviewStatus: 'completed', reviewResult: { reviewAnswer: 'RED', reviewRejectType: 'RETRY', rejectLabels: ['BAD_PHOTO'] } }, { occurredAt: iso(10) }); // older: ACTION_REQUIRED, arrives last
      const outcomes = (await s.deliverWebhooks()).map((r) => r.outcome);
      expect(outcomes.sort()).toEqual(['APPLIED', 'IGNORED']);
      expect((s.coreEvents('core.events.kyc') as Array<{ payload: { status: string } }>).map((e) => e.payload.status)).toEqual(['PENDING', 'IN_REVIEW']);
      expect((await audits()).find((a) => a.error)!.error).toMatch(/stale/);
    });

    it('KYC: Onfido (no vendor event id) end to end, including its duplicate burst', async () => {
      const res = await s.intake.submitKyc(newKey('kyc'), kycBody('US'));
      const id = (res.body as { verification_id: string }).verification_id;
      await s.deliver();
      const ref = (await txn(id)).providerReference!;
      const { statuses } = await s.emit('onfido', ref, { status: 'complete', result: 'clear' }, { copies: 3, occurredAt: iso(10) });
      expect([...statuses].sort()).toEqual([200, 200, 202]);
      expect(await s.deliverWebhooks()).toEqual([{ outcome: 'APPLIED' }]);
      expect((s.coreEvents('core.events.kyc') as Array<{ payload: { status: string } }>).map((e) => e.payload.status)).toEqual(['PENDING', 'APPROVED']);
    });

    it('payments: USDC/Solana Ed25519-signed webhook end to end', async () => {
      const res = await s.intake.submitPayment(newKey('pay'), {
        rail: 'USDC_SOL', amount_minor_units: 25_000_000, currency: 'USDC',
        source_account: { type: 'INTERNAL', account_id: 'treasury-1' },
        destination_account: { type: 'CRYPTO_ADDRESS', network: 'SOLANA', address: '4Nd1mYQqXn7Zk8Zr1sT9vXq3pLw2eHcB5aJ6uKfD8gRt' },
      });
      const id = (res.body as { transfer_id: string }).transfer_id;
      await s.deliver();
      const ref = (await txn(id)).providerReference!;
      const { statuses } = await s.emit('crypto-usdc', ref, { state: 'failed', failure_code: 'blocked_address' }, { occurredAt: iso(10) });
      expect(statuses).toEqual([202]);
      expect(await s.deliverWebhooks()).toEqual([{ outcome: 'APPLIED' }]);
      expect(paymentEvents().at(-1)).toMatchObject({ payload: { status: 'FAILED', failure_code: 'COMPLIANCE_HOLD' } });
    });
  });
});

import { count, eq } from 'drizzle-orm';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { buildApp } from '../../src/api/app.js';
import { idempotencyKeys, outboxEvents, transactions } from '../../src/db/schema.js';
import { CommandIntake, IdempotencyService } from '../../src/engine/index.js';
import { startTestDb } from '../helpers/pg.js';
import { kycBody, newKey, paymentBody } from '../helpers/stack.js';

let t: Awaited<ReturnType<typeof startTestDb>>;
let app: ReturnType<typeof buildApp>;

beforeAll(async () => {
  t = await startTestDb();
  const intake = new CommandIntake(t.db, new IdempotencyService(t.db));
  app = buildApp({ env: { LOG_LEVEL: 'silent', NODE_ENV: 'test' }, orchestrate: { intake, db: t.db } });
  await app.ready();
});
afterAll(async () => {
  await app.close();
  await t.close();
});
beforeEach(async () => {
  await t.db.delete(idempotencyKeys);
  await t.db.delete(outboxEvents);
  await t.db.delete(transactions);
});

const post = (url: string, body: unknown, key?: string) =>
  app.inject({ method: 'POST', url, payload: body as object, headers: key ? { 'x-idempotency-key': key } : {} });
const rows = async () => ({
  txns: (await t.db.select({ n: count() }).from(transactions))[0]!.n,
  outbox: (await t.db.select({ n: count() }).from(outboxEvents))[0]!.n,
});

describe('POST /v1/orchestrate/payments', () => {
  it('accepts with 202 and atomically persists intent + outbox command + idempotent response', async () => {
    const key = newKey();
    const res = await post('/v1/orchestrate/payments', paymentBody(), key);
    expect(res.statusCode).toBe(202);
    const body = res.json();
    expect(body).toMatchObject({ status: 'QUEUED', idempotency_key: key });

    const [txn] = await t.db.select().from(transactions);
    expect(txn).toMatchObject({ id: body.transfer_id, domain: 'PAYMENT', status: 'QUEUED', entityId: body.transfer_id, idempotencyKey: key });
    const [ob] = await t.db.select().from(outboxEvents);
    expect(ob).toMatchObject({ topic: 'commands.payments.outbound', partitionKey: body.transfer_id, status: 'PENDING', payload: { transaction_id: body.transfer_id, domain: 'PAYMENT' } });
    const [idem] = await t.db.select().from(idempotencyKeys);
    expect(idem).toMatchObject({ status: 'COMPLETED', responseStatus: 202 });
  });

  it('replays the same response for a retry: no second transaction or command', async () => {
    const key = newKey();
    const first = await post('/v1/orchestrate/payments', paymentBody(), key);
    const second = await post('/v1/orchestrate/payments', paymentBody(), key);
    expect(second.statusCode).toBe(202);
    expect(second.headers['idempotent-replay']).toBe('true');
    expect(second.json()).toEqual(first.json());
    expect(await rows()).toEqual({ txns: 1, outbox: 1 });
  });

  it('rejects the same key with a different body (422) and leaves state untouched', async () => {
    const key = newKey();
    await post('/v1/orchestrate/payments', paymentBody(), key);
    const res = await post('/v1/orchestrate/payments', paymentBody({ amount_minor_units: 999 }), key);
    expect(res.statusCode).toBe(422);
    expect(res.json().error).toBe('idempotency_key_reused');
    expect(await rows()).toEqual({ txns: 1, outbox: 1 });
  });

  it('lets exactly one of 8 concurrent identical requests create the transfer', async () => {
    const key = newKey();
    const results = await Promise.all(Array.from({ length: 8 }, () => post('/v1/orchestrate/payments', paymentBody(), key)));
    const codes = results.map((r) => r.statusCode);
    expect(codes.filter((c) => c === 202).length).toBeGreaterThanOrEqual(1);
    expect(codes.every((c) => c === 202 || c === 409)).toBe(true);
    expect(await rows()).toEqual({ txns: 1, outbox: 1 });
    expect(new Set(results.filter((r) => r.statusCode === 202).map((r) => r.json().transfer_id)).size).toBe(1);
  });

  it('requires the idempotency header', async () => {
    const res = await post('/v1/orchestrate/payments', paymentBody());
    expect(res.statusCode).toBe(400);
    expect(res.json().error).toBe('missing_idempotency_key');
  });

  it('rejects a body key that disagrees with the header', async () => {
    const res = await post('/v1/orchestrate/payments', paymentBody({ idempotency_key: 'something-else-123' }), newKey());
    expect(res.statusCode).toBe(400);
    expect(res.json().error).toBe('idempotency_key_mismatch');
  });

  it('validates against the canonical schema, without burning the key', async () => {
    const key = newKey();
    const bad = await post('/v1/orchestrate/payments', paymentBody({ amount_minor_units: 10.5 }), key);
    expect(bad.statusCode).toBe(400);
    expect(bad.json().issues.map((i: { path: string }) => i.path)).toEqual(['amount_minor_units']);
    const wrongCurrency = await post('/v1/orchestrate/payments', paymentBody({ currency: 'USD' }), key); // cross-field rule
    expect(wrongCurrency.json().issues).toEqual([{ path: 'currency', message: 'SEPA_INST does not support USD' }]);
    expect(await rows()).toEqual({ txns: 0, outbox: 0 });
    expect((await post('/v1/orchestrate/payments', paymentBody(), key)).statusCode).toBe(202); // same key still usable
  });

  it('rejects non-object bodies', async () => {
    const res = await app.inject({ method: 'POST', url: '/v1/orchestrate/payments', payload: '[1,2]', headers: { 'x-idempotency-key': newKey(), 'content-type': 'application/json' } });
    expect(res.statusCode).toBe(400);
  });
});

describe('POST /v1/orchestrate/kyc and GET', () => {
  it('queues a KYC command keyed by the user id so one user stays ordered', async () => {
    const body = kycBody('DE', 'user-42');
    const res = await post('/v1/orchestrate/kyc', body, newKey());
    expect(res.statusCode).toBe(202);
    const [ob] = await t.db.select().from(outboxEvents);
    expect(ob).toMatchObject({ topic: 'commands.kyc.outbound', partitionKey: 'user-42' });
    const [txn] = await t.db.select().from(transactions).where(eq(transactions.id, res.json().verification_id));
    expect(txn).toMatchObject({ domain: 'KYC', entityId: 'user-42' });
  });

  it('does not let a payment key collide with a KYC key', async () => {
    const key = newKey();
    expect((await post('/v1/orchestrate/payments', paymentBody(), key)).statusCode).toBe(202);
    expect((await post('/v1/orchestrate/kyc', kycBody(), key)).statusCode).toBe(202);
  });

  it('exposes transaction state without vendor internals; 404/400 for bad ids', async () => {
    const created = await post('/v1/orchestrate/payments', paymentBody(), newKey());
    const got = await app.inject(`/v1/orchestrate/transactions/${created.json().transfer_id}`);
    expect(got.statusCode).toBe(200);
    expect(got.json()).toMatchObject({ domain: 'PAYMENT', status: 'QUEUED', provider_used: null });
    expect((await app.inject('/v1/orchestrate/transactions/00000000-0000-4000-8000-000000000000')).statusCode).toBe(404);
    expect((await app.inject('/v1/orchestrate/transactions/not-a-uuid')).statusCode).toBe(400);
  });
});

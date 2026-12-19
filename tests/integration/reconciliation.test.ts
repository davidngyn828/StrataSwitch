import { eq } from 'drizzle-orm';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { transactions } from '../../src/db/schema.js';
import type { AttemptRecord } from '../../src/engine/index.js';
import { redisAvailable, startTestRedis, type TestRedis } from '../helpers/redis.js';
import { buildStack, newKey, paymentBody, type Stack } from '../helpers/stack.js';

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
const B = 'sepa-rail-b';
const admin = { 'x-admin-key': 'admin-key-0123456789abcdef' };
const created = (v: string) => s.sandbox.vendors[v]!.createdCount();
const txn = async (id: string) => (await s.db.select().from(transactions).where(eq(transactions.id, id)))[0]!;
const ops = () => s.broker.messages('ops.reconciliation').map((m) => JSON.parse(m.value));
const later = (ms: number) => new Date(Date.now() + ms);

/** Deliver the pending command, then broker-redeliver until the worker settles (success, failure or parked). */
async function settle() {
  await s.deliver();
  for (let i = 0; i < 3; i++) await s.redeliverAll();
}

/** A payment that A executed but never confirmed, until it is parked as NEEDS_RECONCILIATION. */
async function parkedPayment() {
  s.sandbox.chaos.configure(A, { failAfterCommit: 1000 });
  const id = ((await s.intake.submitPayment(newKey('p'), paymentBody())).body as { transfer_id: string }).transfer_id;
  await settle();
  expect(await txn(id)).toMatchObject({ status: 'NEEDS_RECONCILIATION', failureCode: null });
  expect(created(A)).toBe(1);
  return id;
}
/** The vendor recovers and its circuit has cooled down (the ambiguous 500s that parked it tripped the breaker). */
const heal = async () => {
  s.sandbox.chaos.configure(A, { failAfterCommit: 0, down: false });
  await s.breaker.reset(s.paymentCircuitKey(A, 'SEPA_INST'));
};

describe.skipIf(!redisAvailable)('NEEDS_RECONCILIATION', () => {
  beforeEach(async () => {
    await s.reset();
    await s.seed();
  });

  it('raises one ops alert when parked (and nothing on Core\'s canonical stream)', async () => {
    const id = await parkedPayment();
    await s.relay.flush();
    expect(ops()).toMatchObject([{ event_type: 'reconciliation.required', transaction_id: id, domain: 'PAYMENT', provider_id: A }]);
    expect(s.coreEvents('core.events.payment')).toHaveLength(0);
  });

  it('re-checks after a backoff: the same vendor replays its idempotency key, so the payment resolves without a duplicate', async () => {
    const id = await parkedPayment();
    await heal();

    expect(await s.reconciliation.sweep(later(100))).toEqual({ requeued: [], escalated: [] }); // not due yet
    expect((await s.reconciliation.sweep(later(5_000))).requeued).toEqual([id]);
    expect(await s.deliver()).toEqual([]);

    expect(await txn(id)).toMatchObject({ status: 'SUBMITTED', providerUsed: A });
    expect([created(A), created(B)]).toEqual([1, 0]); // exactly one payment exists, B never asked
    const events = s.coreEvents('core.events.payment');
    expect(events).toHaveLength(1);
    expect(events[0]).toMatchObject({ event_type: 'payment.submitted', entity_id: id, payload: { status: 'SUBMITTED', provider_used: A } });
    expect(await s.reconciliation.list()).toEqual([]);
  });

  it('stays pinned to the vendor that may have acted: while it is still down nothing fails over, and it is retried with backoff', async () => {
    const id = await parkedPayment();
    s.sandbox.chaos.configure(A, { failAfterCommit: 0, down: true });

    await s.reconciliation.sweep(later(5_000));
    await settle();
    expect(await txn(id)).toMatchObject({ status: 'NEEDS_RECONCILIATION' });
    expect(created(B)).toBe(0);
    await s.relay.flush();
    expect(ops()).toHaveLength(1); // re-parking is not re-alerted

    // the backoff doubles: 1s, then 2s since the last park
    expect((await s.reconciliation.sweep(later(1_500))).requeued).toEqual([]);
    await heal();
    expect((await s.reconciliation.sweep(later(10_000))).requeued).toEqual([id]);
    await s.deliver();
    expect(await txn(id)).toMatchObject({ status: 'SUBMITTED', providerUsed: A });
    expect([created(A), created(B)]).toEqual([1, 0]);
  });

  it('escalates to a human after maxSweeps, alerts, and stops touching it', async () => {
    const id = await parkedPayment();
    s.sandbox.chaos.configure(A, { failAfterCommit: 0, down: true });
    for (let i = 0; i < 3; i++) {
      expect((await s.reconciliation.sweep(later(60_000 * (i + 1)))).requeued).toEqual([id]);
      await settle();
    }
    const last = await s.reconciliation.sweep(later(600_000));
    expect(last).toEqual({ requeued: [], escalated: [id] });
    expect(await txn(id)).toMatchObject({ status: 'NEEDS_RECONCILIATION', failureCode: 'RECONCILIATION_ESCALATED' });
    await s.relay.flush();
    expect(ops().map((e) => e.event_type)).toEqual(['reconciliation.required', 'reconciliation.escalated']);
    expect(await s.reconciliation.sweep(later(900_000))).toEqual({ requeued: [], escalated: [] }); // idempotent
    expect(await s.reconciliation.list()).toMatchObject([{ id, escalated: true, sweeps: 3, provider_id: A }]);
  });

  it('never replays automatically past the vendor idempotency window (a replay could create a second payment)', async () => {
    const id = await parkedPayment();
    await heal();
    const res = await s.reconciliation.sweep(later(2 * 3_600_000));
    expect(res).toEqual({ requeued: [], escalated: [id] });
    expect(created(A)).toBe(1);
    await s.relay.flush();
    expect(ops().at(-1)).toMatchObject({ event_type: 'reconciliation.escalated', reason: 'older than vendor idempotency window' });
  });

  it('two sweepers racing re-queue a transaction exactly once', async () => {
    const id = await parkedPayment();
    await heal();
    const [x, y] = await Promise.all([s.reconciliation.sweep(later(5_000)), s.reconciliation.sweep(later(5_000))]);
    expect([...x.requeued, ...y.requeued]).toEqual([id]);
    await s.deliver();
    expect(created(A)).toBe(1);
    expect(s.coreEvents('core.events.payment')).toHaveLength(1);
  });

  describe('operator API', () => {
    const call = (method: 'GET' | 'POST', url: string, payload?: object, headers: Record<string, string> = admin) =>
      s.app.inject({ method, url, payload, headers });

    it('lists, retries an escalated one once the vendor is healthy, and refuses ids that are not waiting', async () => {
      const id = await parkedPayment();
      await s.reconciliation.sweep(later(2 * 3_600_000)); // escalated by age
      expect((await call('GET', '/admin/reconciliation')).json().entries).toMatchObject([{ id, escalated: true, provider_id: A }]);
      expect((await call('GET', '/admin/reconciliation', undefined, {})).statusCode).toBe(401);

      await heal();
      expect((await call('POST', `/admin/reconciliation/${id}/retry`)).json()).toEqual({ result: 'REQUEUED' });
      await s.deliver();
      expect(await txn(id)).toMatchObject({ status: 'SUBMITTED', providerUsed: A, failureCode: null });
      expect(created(A)).toBe(1);

      expect((await call('POST', `/admin/reconciliation/${id}/retry`)).statusCode).toBe(404); // no longer waiting
      expect((await call('POST', '/admin/reconciliation/not-a-uuid/retry')).statusCode).toBe(400);
    });

    it('write-off declares the payment FAILED and emits the canonical failure event; requires who and why', async () => {
      const id = await parkedPayment();
      expect((await call('POST', `/admin/reconciliation/${id}/write-off`, {})).statusCode).toBe(400);
      expect((await call('POST', `/admin/reconciliation/${id}/write-off`, { by: 'ana', reason: 'x' })).statusCode).toBe(400);
      const res = await call('POST', `/admin/reconciliation/${id}/write-off`, { by: 'ana', reason: 'vendor dashboard shows no transfer' });
      expect(res.json()).toEqual({ result: 'WRITTEN_OFF' });
      expect(await s.deliver()).toEqual([]);

      expect(await txn(id)).toMatchObject({ status: 'FAILED', failureCode: 'RECONCILIATION_WRITE_OFF' });
      expect(s.coreEvents('core.events.payment')).toMatchObject([{ event_type: 'payment.updated', payload: { status: 'FAILED', failure_code: 'PROVIDER_ERROR', failure_message: expect.stringContaining('ana') } }]);
      const log = (await txn(id)).providerAttempts as AttemptRecord[];
      expect(log.at(-1)).toMatchObject({ outcome: 'WRITE_OFF' });
      expect(await s.reconciliation.list()).toEqual([]);
    });
  });
});

import { eq } from 'drizzle-orm';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { CanonicalEventSchema } from '../../src/canonical/index.js';
import { transactions } from '../../src/db/schema.js';
import { RetryLaterError, ALL_COMMAND_TOPICS } from '../../src/messaging/index.js';
import type { AttemptRecord } from '../../src/engine/index.js';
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
const B = 'sepa-rail-b';
const created = (id: string) => s.sandbox.vendors[id]!.createdCount();
const received = (id: string) => s.sandbox.chaos.stats(id).received;

async function submitPayment(over: Record<string, unknown> = {}) {
  const res = await s.intake.submitPayment(newKey('pay'), paymentBody(over));
  expect(res.status).toBe(202);
  return (res.body as { transfer_id: string }).transfer_id;
}
async function submitKyc(country = 'DE', userId?: string) {
  const res = await s.intake.submitKyc(newKey('kyc'), kycBody(country, userId));
  expect(res.status).toBe(202);
  return (res.body as { verification_id: string }).verification_id;
}
const txn = async (id: string) => (await s.db.select().from(transactions).where(eq(transactions.id, id)))[0]!;
const outcomes = async (id: string) => ((await txn(id)).providerAttempts as AttemptRecord[]).map((a) => `${a.provider}:${a.outcome}`);

describe.skipIf(!redisAvailable)('OutboundWorker – Flow 1 end to end', () => {
  beforeEach(async () => {
    await s.reset();
    await s.seed();
  });

  describe('happy path', () => {
    it('routes a payment, calls the vendor once, persists the outcome and stages a canonical event atomically', async () => {
      const id = await submitPayment();
      expect(await s.deliver()).toEqual([]);

      const t = await txn(id);
      expect(t).toMatchObject({ status: 'SUBMITTED', providerUsed: A, failureCode: null });
      expect(t.providerReference).toMatch(/^sct_/);
      expect(await outcomes(id)).toEqual([`${A}:SUCCESS`]);
      expect(created(A)).toBe(1);

      const events = s.coreEvents('core.events.payment');
      expect(events).toHaveLength(1);
      expect(CanonicalEventSchema.safeParse(events[0]).success).toBe(true);
      expect(events[0]).toMatchObject({ event_type: 'payment.submitted', entity_id: id, provider_id: A, payload: { status: 'SUBMITTED', provider_used: A } });
    });

    it('is idempotent on redelivery: a handled command never calls the vendor or emits twice', async () => {
      const id = await submitPayment();
      await s.deliver();
      expect(await s.redeliverAll()).toEqual([]);
      expect(created(A)).toBe(1);
      expect(s.coreEvents('core.events.payment')).toHaveLength(1);
      expect((await txn(id)).version).toBe(1);
    });

    it('ignores malformed commands and commands for unknown transactions instead of looping forever', async () => {
      const bad = { topic: 'commands.payments.outbound', partition: 0, offset: '0', key: 'x', headers: {} };
      await expect(s.worker.handle({ ...bad, value: 'not json' })).resolves.toBeUndefined();
      await expect(s.worker.handle({ ...bad, value: JSON.stringify({ transaction_id: crypto.randomUUID(), domain: 'PAYMENT' }) })).resolves.toBeUndefined();
    });
  });

  describe('failover on pre-execution failures', () => {
    it('falls back to rail B in the same delivery when rail A is down (503), and A never created anything', async () => {
      s.sandbox.chaos.configure(A, { down: true });
      const id = await submitPayment();
      expect(await s.deliver()).toEqual([]);

      expect(await outcomes(id)).toEqual([`${A}:FALLBACK`, `${B}:SUCCESS`]);
      expect(await txn(id)).toMatchObject({ status: 'SUBMITTED', providerUsed: B });
      expect([created(A), created(B)]).toEqual([0, 1]);
      expect(s.coreEvents('core.events.payment')[0]).toMatchObject({ provider_id: B, payload: { provider_used: B } });
    });

    it('falls back when rail A is rate limiting us (429)', async () => {
      s.sandbox.chaos.configure(A, { failNext: 1, failStatus: 429 });
      const id = await submitPayment();
      await s.deliver();
      expect(await outcomes(id)).toEqual([`${A}:FALLBACK`, `${B}:SUCCESS`]);
    });

    it('trips A\'s circuit after repeated failures, then routes later payments straight to B without touching A', async () => {
      s.sandbox.chaos.configure(A, { down: true });
      const ids: string[] = [];
      for (let i = 0; i < 3; i++) { ids.push(await submitPayment()); await s.deliver(); } // 3 failures = minRequests
      expect(received(A)).toBe(3);

      const sixth = await submitPayment();
      await s.deliver();
      expect(received(A)).toBe(3); // A was not contacted at all
      expect(await outcomes(sixth)).toEqual([`${B}:SUCCESS`]); // not even a FALLBACK record: A was filtered out
      expect(await txn(sixth)).toMatchObject({ status: 'SUBMITTED', providerUsed: B });
      for (const id of ids) expect((await txn(id)).providerUsed).toBe(B);
      expect((await s.breaker.snapshot(s.paymentCircuitKey(A, 'SEPA_INST'))).state).toBe('OPEN');
    });

    it('shifts to B when our own rate limiter has no token for A (instead of risking a 429)', async () => {
      s.clock.frozen = Date.now();
      for (let i = 0; i < 50; i++) await s.limiter.tryAcquire(A, { ratePerSec: 50 }); // drain A's bucket
      const id = await submitPayment();
      await s.deliver();
      const attempts = (await txn(id)).providerAttempts as AttemptRecord[];
      expect(attempts.map((a) => `${a.provider}:${a.outcome}`)).toEqual([`${A}:FALLBACK`, `${B}:SUCCESS`]);
      expect(attempts[0]).toMatchObject({ kind: 'RATE_LIMITED_LOCAL' });
      expect(received(A)).toBe(0);
    });
  });

  describe('never double-pays on ambiguous outcomes', () => {
    it('vendor commits then answers 500: does NOT fall back; retries the SAME vendor, which dedups', async () => {
      s.sandbox.chaos.configure(A, { failAfterCommit: 1 });
      const id = await submitPayment();

      const errors = await s.deliver();
      expect(errors).toHaveLength(1);
      expect(errors[0]).toBeInstanceOf(RetryLaterError);
      expect(await txn(id)).toMatchObject({ status: 'QUEUED' });
      expect(await outcomes(id)).toEqual([`${A}:AMBIGUOUS`]);
      expect([created(A), created(B)]).toEqual([1, 0]); // it happened at A; B untouched

      expect(await s.redeliverAll()).toEqual([]); // broker redelivery
      expect(await txn(id)).toMatchObject({ status: 'SUBMITTED', providerUsed: A });
      expect([created(A), created(B)]).toEqual([1, 0]); // still exactly one payment
      expect(s.coreEvents('core.events.payment')).toHaveLength(1);
    });

    it('a timeout is ambiguous too: no fallback', async () => {
      s.sandbox.chaos.configure(A, { latencyMs: 1500, failNext: 0 });
      const id = await submitPayment();
      const errors = await s.deliver();
      expect(errors[0]).toBeInstanceOf(RetryLaterError);
      expect(await outcomes(id)).toEqual([`${A}:AMBIGUOUS`]);
      expect(created(B)).toBe(0);
    });

    it('survives a crash after the vendor accepted but before we recorded it: redelivery is pinned to A even though A is now down', async () => {
      const adapter = s.registry.getPayment(A);
      const real = adapter.initiateTransfer.bind(adapter);
      adapter.initiateTransfer = async (...args) => {
        await real(...args); // vendor accepted…
        throw new Error('simulated process crash'); // …we die before writing anything
      };
      const id = await submitPayment();
      try {
        const errors = await s.deliver();
        expect(errors[0]).toMatchObject({ message: 'simulated process crash' });
      } finally {
        delete (adapter as { initiateTransfer?: unknown }).initiateTransfer;
      }
      expect(created(A)).toBe(1);
      expect(await outcomes(id)).toEqual([`${A}:IN_FLIGHT`]); // the durable marker written before the call

      s.sandbox.chaos.configure(A, { down: true }); // A is now unavailable: a naive router would pick B and double-pay
      const again = await s.redeliverAll();
      expect(again[0]).toBeInstanceOf(RetryLaterError);
      expect(created(B)).toBe(0);
      expect(received(B)).toBe(0);
      expect(await txn(id)).toMatchObject({ status: 'QUEUED' });

      s.sandbox.chaos.configure(A, { down: false }); // A recovers; same-vendor retry dedups on the idempotency key
      expect(await s.redeliverAll()).toEqual([]);
      expect(await txn(id)).toMatchObject({ status: 'SUBMITTED', providerUsed: A });
      expect([created(A), created(B)]).toEqual([1, 0]);
    });

    it('parks as NEEDS_RECONCILIATION (no event, no fallback) when ambiguity persists past maxRounds', async () => {
      s.sandbox.chaos.configure(A, { failAfterCommit: 20 });
      const id = await submitPayment();
      for (let round = 0; round < 3; round++) {
        const errors = round === 0 ? await s.deliver() : await s.redeliverAll();
        if (round < 2) expect(errors[0]).toBeInstanceOf(RetryLaterError);
        else expect(errors).toEqual([]); // gave up cleanly
      }
      expect(await txn(id)).toMatchObject({ status: 'NEEDS_RECONCILIATION' });
      expect([created(A), created(B)]).toEqual([1, 0]);
      expect(s.coreEvents('core.events.payment')).toHaveLength(0);
    });
  });

  describe('terminal failures are reported canonically', () => {
    it('a vendor 4xx fails the payment without trying another vendor', async () => {
      s.sandbox.chaos.configure(A, { failNext: 1, failStatus: 422 });
      const id = await submitPayment();
      expect(await s.deliver()).toEqual([]);
      expect(await outcomes(id)).toEqual([`${A}:REJECTED`]);
      expect(await txn(id)).toMatchObject({ status: 'FAILED', failureCode: 'PROVIDER_ERROR' });
      expect(created(B)).toBe(0);
      expect(s.coreEvents('core.events.payment')[0]).toMatchObject({ event_type: 'payment.updated', payload: { status: 'FAILED', failure_code: 'PROVIDER_ERROR' } });
      expect((await s.breaker.snapshot(s.paymentCircuitKey(A, 'SEPA_INST'))).windowFailures).toBe(0); // a 4xx is not a health failure
    });

    it('no capable provider → FAILED / UNSUPPORTED_CORRIDOR, vendors never contacted', async () => {
      const id = await submitPayment({ amount_minor_units: 10_000_001 });
      expect(await s.deliver()).toEqual([]);
      expect(await txn(id)).toMatchObject({ status: 'FAILED', failureCode: 'UNSUPPORTED_CORRIDOR' });
      expect(received(A) + received(B)).toBe(0);
      const ev = s.coreEvents('core.events.payment')[0];
      expect(CanonicalEventSchema.safeParse(ev).success).toBe(true);
      expect(ev).toMatchObject({ provider_id: 'strataswitch', payload: { status: 'FAILED', failure_code: 'UNSUPPORTED_CORRIDOR' } });
    });

    it('all providers down → retried, then FAILED / RAIL_UNAVAILABLE after maxRounds', async () => {
      s.sandbox.chaos.configure(A, { down: true });
      s.sandbox.chaos.configure(B, { down: true });
      const id = await submitPayment();
      const r1 = await s.deliver();
      const r2 = await s.redeliverAll();
      expect(r1[0]).toBeInstanceOf(RetryLaterError);
      expect(r2[0]).toBeInstanceOf(RetryLaterError);
      expect(await txn(id)).toMatchObject({ status: 'QUEUED' });
      expect(await s.redeliverAll()).toEqual([]);
      expect(await txn(id)).toMatchObject({ status: 'FAILED', failureCode: 'RAIL_UNAVAILABLE' });
      expect(s.coreEvents('core.events.payment')[0]).toMatchObject({ payload: { status: 'FAILED', failure_code: 'RAIL_UNAVAILABLE' } });
    });

    it('open circuits are an outage (retry), not "unsupported": recovers once the circuits close', async () => {
      await s.breaker.setOverride(s.paymentCircuitKey(A, 'SEPA_INST'), 'FORCE_OPEN');
      await s.breaker.setOverride(s.paymentCircuitKey(B, 'SEPA_INST'), 'FORCE_OPEN');
      const id = await submitPayment();
      const errors = await s.deliver();
      expect(errors[0]).toBeInstanceOf(RetryLaterError);
      expect(await txn(id)).toMatchObject({ status: 'QUEUED', failureCode: null });
      expect(received(A) + received(B)).toBe(0);

      await s.breaker.setOverride(s.paymentCircuitKey(A, 'SEPA_INST'), null);
      expect(await s.redeliverAll()).toEqual([]);
      expect(await txn(id)).toMatchObject({ status: 'SUBMITTED', providerUsed: A });
    });
  });

  describe('KYC', () => {
    it('routes EU applicants to Sumsub and emits kyc.updated keyed by the user', async () => {
      const id = await submitKyc('DE', 'user-eu-1');
      await s.deliver();
      expect(await txn(id)).toMatchObject({ status: 'SUBMITTED', providerUsed: 'sumsub' });
      const ev = s.coreEvents('core.events.kyc')[0];
      expect(CanonicalEventSchema.safeParse(ev).success).toBe(true);
      expect(ev).toMatchObject({ event_type: 'kyc.updated', entity_id: 'user-eu-1', provider_id: 'sumsub', payload: { status: 'PENDING', verification_id: id } });
    });

    it('fails over to Onfido when Sumsub errors (KYC is retry-safe, even on a 500)', async () => {
      s.sandbox.chaos.configure('sumsub', { failNext: 1, failStatus: 500 });
      const id = await submitKyc('FR');
      await s.deliver();
      expect(await outcomes(id)).toEqual(['sumsub:FALLBACK', 'onfido:SUCCESS']);
      expect((await txn(id)).providerUsed).toBe('onfido');
    });

    it('routes US applicants straight to Onfido', async () => {
      const id = await submitKyc('US');
      await s.deliver();
      expect(await outcomes(id)).toEqual(['onfido:SUCCESS']);
      expect(received('sumsub')).toBe(0);
    });

    it('an uncovered country is REJECTED / UNSUPPORTED_COUNTRY in canonical terms', async () => {
      const id = await submitKyc('JP', 'user-jp');
      await s.deliver();
      expect(await txn(id)).toMatchObject({ status: 'FAILED', failureCode: 'NO_ROUTE' });
      expect(s.coreEvents('core.events.kyc')[0]).toMatchObject({ entity_id: 'user-jp', payload: { status: 'REJECTED', rejection_reasons: ['UNSUPPORTED_COUNTRY'] } });
    });

    it('every capable vendor down → retried, then FAILED / PROVIDER_UNAVAILABLE (not a REJECTED identity decision)', async () => {
      s.sandbox.chaos.configure('sumsub', { down: true });
      s.sandbox.chaos.configure('onfido', { down: true });
      const id = await submitKyc('DE', 'user-down');
      for (let i = 0; i < 6; i++) await (i === 0 ? s.deliver() : s.redeliverAll());
      expect(await txn(id)).toMatchObject({ status: 'FAILED', failureCode: 'ALL_PROVIDERS_UNAVAILABLE' });
      const ev = s.coreEvents('core.events.kyc');
      expect(ev).toHaveLength(1);
      expect(CanonicalEventSchema.safeParse(ev[0]).success).toBe(true);
      expect(ev[0]).toMatchObject({ entity_id: 'user-down', provider_id: 'strataswitch', payload: { status: 'FAILED', failure_code: 'PROVIDER_UNAVAILABLE', rejection_reasons: [] } });
    });

    it('a vendor refusing the request itself is FAILED / REQUEST_REJECTED, with no fallback', async () => {
      s.sandbox.chaos.configure('sumsub', { failNext: 1, failStatus: 400 });
      const id = await submitKyc('DE', 'user-bad');
      await s.deliver();
      expect(await txn(id)).toMatchObject({ status: 'FAILED', failureCode: 'PROVIDER_REJECTED' });
      expect(s.coreEvents('core.events.kyc')[0]).toMatchObject({ payload: { status: 'FAILED', failure_code: 'REQUEST_REJECTED' } });
      expect(received('onfido')).toBe(0);
    });
  });

  describe('through the real broker', () => {
    it('intake → outbox → relay → broker → worker → outbox → core events, with a provider outage mid-stream', async () => {
      s.sandbox.chaos.configure(A, { down: true });
      const consumer = s.broker.consumer();
      await consumer.start({ groupId: 'outbound-workers', topics: [...ALL_COMMAND_TOPICS], handler: (m) => s.worker.handle(m) });
      s.relay.start();
      try {
        const ids = [await submitPayment(), await submitPayment(), await submitKyc('DE'), await submitPayment()];
        const deadline = Date.now() + 8_000;
        for (;;) {
          const statuses = await Promise.all(ids.map(async (id) => (await txn(id)).status));
          if (statuses.every((st) => st === 'SUBMITTED')) break;
          if (Date.now() > deadline) throw new Error(`stuck: ${statuses.join(',')}`);
          await new Promise((r) => setTimeout(r, 20));
        }
        for (const d = Date.now() + 5_000; s.coreEvents('core.events.payment').length < 3 || s.coreEvents('core.events.kyc').length < 1; ) {
          if (Date.now() > d) break; // the relay publishes the resulting events on its next poll
          await new Promise((r) => setTimeout(r, 20));
        }
        expect(s.coreEvents('core.events.payment')).toHaveLength(3);
        expect(s.coreEvents('core.events.kyc')).toHaveLength(1);
        expect(created(A)).toBe(0);
        expect(created(B)).toBe(3);
      } finally {
        await consumer.stop();
        await s.relay.stop();
      }
    });
  });
});

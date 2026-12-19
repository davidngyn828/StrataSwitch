import { eq } from 'drizzle-orm';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { InitiateVerificationRequestSchema, rawWebhookTopic } from '../../src/canonical/index.js';
import { transactions } from '../../src/db/schema.js';
import type { AttemptRecord } from '../../src/engine/index.js';
import { redisAvailable, startTestRedis, type TestRedis } from '../helpers/redis.js';
import { buildStack, kycBody, newKey, paymentBody, type Stack } from '../helpers/stack.js';

/**
 * Milestone 6: the three promises of the spec, proven end to end against the real gateway, router,
 * breaker, relay, workers, Postgres semantics and mock vendors. No mocks inside the engine.
 */
let tr: TestRedis | null;
let s: Stack;
beforeAll(async () => {
  tr = await startTestRedis();
  if (tr) s = await buildStack(tr.url, { breaker: { minRequests: 5, errorThreshold: 0.5, cooldownMs: 60_000 }, worker: { maxRounds: 100 } });
});
afterAll(async () => {
  await s?.close();
  await tr?.stop();
});

const A = 'sepa-rail-a';
const B = 'sepa-rail-b';
const admin = { 'x-admin-key': 'admin-key-0123456789abcdef' };
const txn = async (id: string) => (await s.db.select().from(transactions).where(eq(transactions.id, id)))[0]!;
const attempts = async (id: string) => ((await txn(id)).providerAttempts as AttemptRecord[]).map((a) => `${a.provider}:${a.outcome}`);
const received = (v: string) => s.sandbox.chaos.stats(v).received;
/**
 * Deliver everything, then keep redelivering (as a broker does after a thrown handler) while advancing the
 * rate-limiter clock, until nothing is pending. Vendors are rate limited (Onfido 5/s) so a burst legitimately
 * needs several rounds; "zero dropped" means every command is eventually completed, not that none ever waits.
 */
let tick = 0;
const t0 = Date.now();
async function drain(maxRounds = 40): Promise<number> {
  let rounds = 0;
  for (let errors = await s.deliver(); errors.length && rounds < maxRounds; rounds++) {
    s.clock.frozen = t0 + (tick += 5_000);
    errors = await s.redeliverAll();
  }
  expect(rounds).toBeLessThan(maxRounds);
  return rounds;
}
const iso = (sec: number) => new Date(Date.UTC(2030, 0, 1, 0, 0, sec)).toISOString();

const postJson = (path: string, body: unknown) =>
  s.app.inject({ method: 'POST', url: path, payload: body as object, headers: { 'x-idempotency-key': newKey() } });
const patchRoute = (body: Record<string, unknown>) => s.app.inject({ method: 'PATCH', url: '/admin/routes', payload: body, headers: admin });

describe.skipIf(!redisAvailable)('Milestone 6 – failover, dedup and hot-swap', () => {
  beforeEach(async () => {
    await s.reset();
    await s.seed();
  });

  describe('1. circuit breaker failover', () => {
    it('trips after 5 failures on provider A, then the 6th request goes straight to B without touching A', async () => {
      s.sandbox.chaos.configure(A, { down: true });
      const ids: string[] = [];
      for (let i = 0; i < 5; i++) {
        ids.push(((await s.intake.submitPayment(newKey('p'), paymentBody({ amount_minor_units: 1000 + i }))).body as { transfer_id: string }).transfer_id);
        expect(await s.deliver()).toEqual([]);
      }
      // each of the first five tried A (failed, safe to fall back: nothing was executed) and succeeded on B
      for (const id of ids) {
        expect(await attempts(id)).toEqual([`${A}:FALLBACK`, `${B}:SUCCESS`]);
        expect(await txn(id)).toMatchObject({ status: 'SUBMITTED', providerUsed: B });
      }
      expect(received(A)).toBe(5);
      expect((await s.breaker.snapshot(s.paymentCircuitKey(A, 'SEPA_INST'))).state).toBe('OPEN');

      const sixth = ((await s.intake.submitPayment(newKey('p'), paymentBody({ amount_minor_units: 2000 }))).body as { transfer_id: string }).transfer_id;
      await s.deliver();
      expect(await attempts(sixth)).toEqual([`${B}:SUCCESS`]); // A was never contacted
      expect(received(A)).toBe(5);
      expect(s.sandbox.vendors[B]!.createdCount()).toBe(6);
    });

    it('exposes the open circuit to operators', async () => {
      s.sandbox.chaos.configure(A, { down: true });
      for (let i = 0; i < 5; i++) {
        await s.intake.submitPayment(newKey('p'), paymentBody({ amount_minor_units: 1000 + i }));
        await s.deliver();
      }
      const key = s.paymentCircuitKey(A, 'SEPA_INST');
      expect((await s.breaker.snapshot(key)).state).toBe('OPEN');
      // operator view of the same circuit
      const r = await s.app.inject({ url: `/admin/circuits/${encodeURIComponent(key)}`, headers: admin });
      expect(r.json()).toMatchObject({ key, state: 'OPEN', override: null });
      expect(r.json().openedAt).toBeGreaterThan(0);
    });

    it('never double-pays on an ambiguous failure, even while failing over', async () => {
      s.sandbox.chaos.configure(A, { failAfterCommit: 1 }); // A executes the transfer but answers 500
      const id = ((await s.intake.submitPayment(newKey('p'), paymentBody())).body as { transfer_id: string }).transfer_id;
      await s.deliver();
      expect(s.sandbox.vendors[A]!.createdCount() + s.sandbox.vendors[B]!.createdCount()).toBe(1);
      expect((await attempts(id)).some((a) => a.startsWith(`${B}:`))).toBe(false); // B never asked
    });

    it('an operator can pin a circuit open (and release it) with no restart', async () => {
      const key = s.paymentCircuitKey(A, 'SEPA_INST');
      const pin = await s.app.inject({ method: 'PUT', url: `/admin/circuits/${encodeURIComponent(key)}`, payload: { override: 'FORCE_OPEN' }, headers: admin });
      expect(pin.json()).toMatchObject({ override: 'FORCE_OPEN' });
      const id1 = ((await s.intake.submitPayment(newKey('p'), paymentBody())).body as { transfer_id: string }).transfer_id;
      await s.deliver();
      expect(await attempts(id1)).toEqual([`${B}:SUCCESS`]);
      expect(received(A)).toBe(0);

      await s.app.inject({ method: 'PUT', url: `/admin/circuits/${encodeURIComponent(key)}`, payload: { override: null }, headers: admin });
      const id2 = ((await s.intake.submitPayment(newKey('p'), paymentBody({ amount_minor_units: 77 }))).body as { transfer_id: string }).transfer_id;
      await s.deliver();
      expect(await attempts(id2)).toEqual([`${A}:SUCCESS`]);
    });
  });

  describe('2. webhook duplicates', () => {
    it('the same webhook sent 5× in parallel changes downstream state exactly once (gateway → worker, all concurrent)', async () => {
      const id = ((await s.intake.submitPayment(newKey('p'), paymentBody())).body as { transfer_id: string }).transfer_id;
      await s.deliver();
      const ref = (await txn(id)).providerReference!;

      const { statuses } = await s.emit(A, ref, { status: 'ACSC' }, { copies: 5, occurredAt: iso(10), eventId: 'evt-parallel' });
      expect([...statuses].sort()).toEqual([200, 200, 200, 200, 202]);

      await s.relay.flush();
      const msgs = s.broker.messages(rawWebhookTopic(A));
      expect(msgs).toHaveLength(1);
      // worst case on top of gateway dedup: the broker redelivers that one message to 5 consumers at once
      const outcomes = await Promise.all(Array.from({ length: 5 }, () => s.webhookWorker.handle(msgs[0]!).then((o) => o, () => 'RETRY')));
      expect(outcomes.filter((o) => o === 'APPLIED')).toHaveLength(1);
      await s.relay.flush();

      expect(await txn(id)).toMatchObject({ status: 'COMPLETED', version: 2 });
      expect(s.coreEvents('core.events.payment').filter((e: { payload: { status: string } }) => e.payload.status === 'SETTLED')).toHaveLength(1);
    });
  });

  describe('3. zero-downtime switch via PATCH /admin/routes', () => {
    it('shifts 100% of KYC traffic Sumsub → Onfido mid-flight with zero dropped requests', async () => {
      const post = (country = 'DE') => postJson('/v1/orchestrate/kyc', kycBody(country));
      const codes: number[] = [];
      const ids: string[] = [];
      const submit = async () => {
        const r = await post();
        codes.push(r.statusCode);
        ids.push(r.json().verification_id);
      };

      // phase 1: steady state on Sumsub
      await Promise.all(Array.from({ length: 10 }, submit));
      await drain();
      expect(s.sandbox.vendors.sumsub!.createdCount()).toBe(10);

      // phase 2: 20 commands are accepted but not yet processed, 20 more arrive while the flip happens
      await Promise.all(Array.from({ length: 20 }, submit));
      const flip = patchRoute({ domain: 'KYC', name: 'eu-kyc', targets: [{ provider: 'onfido', weight: 100 }], fallback_chain: [], updated_by: 'oncall' });
      await Promise.all([flip, ...Array.from({ length: 20 }, submit)]);
      expect((await flip).statusCode).toBe(200);
      const done = await patchRoute({ domain: 'KYC', name: 'eu-kyc', enabled: true }); // idempotent no-op style patch also fine
      expect(done.json().route).toMatchObject({ version: 3, updatedBy: 'admin-api' });

      // phase 3: everything accepted so far plus new traffic is processed after the flip
      await Promise.all(Array.from({ length: 10 }, submit));
      await drain();

      // zero dropped: every request answered 202 and every verification reached the vendor
      expect(codes).toHaveLength(60);
      expect(codes.every((c) => c === 202)).toBe(true);
      const rows = await Promise.all(ids.map(txn));
      expect(rows.every((r) => r.status === 'SUBMITTED' && r.failureCode === null)).toBe(true);
      expect(new Set(ids).size).toBe(60);

      // 10 done before the flip stay on Sumsub; every command processed after it goes to Onfido, none to Sumsub
      const sumsub = s.sandbox.vendors.sumsub!.createdCount();
      const onfido = s.sandbox.vendors.onfido!.createdCount();
      expect(sumsub).toBe(10);
      expect(onfido).toBe(50);
      expect(rows.filter((r) => r.providerUsed === 'sumsub')).toHaveLength(10);
      expect(rows.filter((r) => r.providerUsed === 'onfido')).toHaveLength(50);
      expect(s.coreEvents('core.events.kyc').filter((e: { event_type: string }) => e.event_type === 'kyc.updated')).toHaveLength(60);
    });

    it('in-flight work is not disturbed: a payment already pinned to vendor A stays there across a switch to B', async () => {
      s.sandbox.chaos.configure(A, { failAfterCommit: 1 }); // A executes the transfer but answers 500: outcome ambiguous
      const id = ((await s.intake.submitPayment(newKey('p'), paymentBody())).body as { transfer_id: string }).transfer_id;
      expect((await s.deliver()).length).toBe(1);
      expect(await txn(id)).toMatchObject({ status: 'QUEUED' });

      // the operator flips 100% of SEPA to B while that command is mid-flight
      expect((await patchRoute({ domain: 'PAYMENT', name: 'sepa', targets: [{ provider: B, weight: 100 }], fallback_chain: [] })).statusCode).toBe(200);
      expect(await s.redeliverAll()).toEqual([]);

      expect(await txn(id)).toMatchObject({ status: 'SUBMITTED', providerUsed: A });
      expect(s.sandbox.vendors[A]!.createdCount() + s.sandbox.vendors[B]!.createdCount()).toBe(1); // exactly one payment exists

      // new work follows the new policy immediately
      const next = ((await s.intake.submitPayment(newKey('p'), paymentBody({ amount_minor_units: 99 }))).body as { transfer_id: string }).transfer_id;
      await s.deliver();
      expect(await txn(next)).toMatchObject({ providerUsed: B });
    });

    it('supports a gradual canary: the live router follows a 90/10 split, sticky per request', async () => {
      expect((await patchRoute({ domain: 'KYC', name: 'eu-kyc', targets: [{ provider: 'sumsub', weight: 90 }, { provider: 'onfido', weight: 10 }] })).statusCode).toBe(200);
      const first = async (key: string) => (await s.router.routeKyc(InitiateVerificationRequestSchema.parse({ idempotency_key: key, ...kycBody('DE') }))).candidates[0]!.providerId;
      const keys = Array.from({ length: 1000 }, () => newKey('c'));
      const picks = await Promise.all(keys.map(first));
      const onfido = picks.filter((p) => p === 'onfido').length;
      expect(onfido).toBeGreaterThan(60); // 10% of 1000 = 100 ± a generous margin
      expect(onfido).toBeLessThan(140);
      expect(await Promise.all(keys.map(first))).toEqual(picks); // same key → same vendor, always

      // finishing the migration: 0/100 means nobody is routed to Sumsub any more
      await patchRoute({ domain: 'KYC', name: 'eu-kyc', targets: [{ provider: 'sumsub', weight: 0 }, { provider: 'onfido', weight: 100 }] });
      expect((await Promise.all(keys.slice(0, 200).map(first))).every((p) => p === 'onfido')).toBe(true);
    });

    it('is atomic and validated: unknown providers, bad weights, stale versions and missing routes are rejected without effect', async () => {
      expect((await s.app.inject({ method: 'PATCH', url: '/admin/routes', payload: {} })).statusCode).toBe(401);
      expect((await patchRoute({ domain: 'KYC', name: 'eu-kyc', targets: [{ provider: 'nope', weight: 100 }] })).statusCode).toBe(400);
      expect((await patchRoute({ domain: 'KYC', name: 'eu-kyc', targets: [{ provider: 'onfido', weight: 0 }] })).statusCode).toBe(400);
      expect((await patchRoute({ domain: 'KYC', name: 'eu-kyc', targets: [{ provider: 'onfido', weight: 50 }, { provider: 'onfido', weight: 50 }] })).statusCode).toBe(400);
      expect((await patchRoute({ domain: 'KYC', name: 'eu-kyc' })).statusCode).toBe(400);
      expect((await patchRoute({ domain: 'KYC', name: 'eu-kyc', targets: [{ provider: 'onfido', weight: 100 }], surprise: 1 })).statusCode).toBe(400);
      expect((await patchRoute({ domain: 'KYC', name: 'missing', enabled: false })).statusCode).toBe(404);
      const ok = await patchRoute({ domain: 'KYC', name: 'eu-kyc', enabled: true, expected_version: 1 });
      expect(ok.statusCode).toBe(200);
      const stale = await patchRoute({ domain: 'KYC', name: 'eu-kyc', enabled: true, expected_version: 1 });
      expect(stale.statusCode).toBe(409);
      expect(stale.json()).toMatchObject({ current_version: 2 });

      const list = await s.app.inject({ url: '/admin/routes?domain=KYC', headers: admin });
      const eu = list.json().routes.find((r: { name: string }) => r.name === 'eu-kyc');
      expect(eu.targets).toEqual([{ provider: 'sumsub', weight: 100 }]); // all rejections left it untouched
    });
  });
});

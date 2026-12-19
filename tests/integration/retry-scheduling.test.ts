import { asc, eq } from 'drizzle-orm';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { PaymentTransferRequestSchema } from '../../src/canonical/index.js';
import { outboxEvents, transactions, webhookAuditLogs } from '../../src/db/schema.js';
import { redisAvailable, startTestRedis, type TestRedis } from '../helpers/redis.js';
import { buildStack, kycBody, newKey, paymentBody, type Stack } from '../helpers/stack.js';

/** Retries are scheduled through the outbox with a real delay; handlers never sleep, so partitions never stall. */
let tr: TestRedis | null;
let s: Stack;
beforeAll(async () => {
  tr = await startTestRedis();
  if (tr) s = await buildStack(tr.url, { worker: { retryBaseMs: 1_000, retryMaxMs: 8_000, maxRounds: 5 }, webhooks: { retryBaseMs: 1_000, retryMaxMs: 8_000, maxAttempts: 5 } });
});
afterAll(async () => {
  await s?.close();
  await tr?.stop();
});

const A = 'sepa-rail-a';
const cmdRows = async () => (await s.db.select().from(outboxEvents).orderBy(asc(outboxEvents.id))).filter((r) => r.topic.startsWith('commands.'));
const submitPayment = async () => ((await s.intake.submitPayment(newKey('p'), paymentBody())).body as { transfer_id: string }).transfer_id;
const txn = async (id: string) => (await s.db.select().from(transactions).where(eq(transactions.id, id)))[0]!;

describe.skipIf(!redisAvailable)('delayed retries (no sleeping in handlers)', () => {
  beforeEach(async () => {
    await s.reset();
    await s.seed();
  });

  it('returns immediately with RETRY and schedules the next attempt in the outbox with exponential backoff', async () => {
    s.sandbox.chaos.configure(A, { failAfterCommit: 1000 }); // every attempt is ambiguous → pinned retries
    const id = await submitPayment();
    const t0 = Date.now();

    const delays: number[] = [];
    for (let round = 0; round < 3; round++) {
      const before = Date.now();
      const errors = await s.deliver(); // handler returns at once; the retry copy is only published when due
      expect(errors).toEqual(['RETRY']);
      expect(Date.now() - before).toBeLessThan(900); // would be ≥1s/2s/4s if the handler slept
      const rows = await cmdRows();
      const last = rows.at(-1)!;
      expect(last.status).toBe('PENDING');
      delays.push(Math.round((last.nextAttemptAt.getTime() - before) / 1000));
      s.relayClock.at = last.nextAttemptAt.getTime() + 1; // time passes: the retry becomes due
    }
    expect(delays).toEqual([1, 2, 4]);
    expect(Date.now() - t0).toBeLessThan(4_000);
    expect(created()).toBe(1); // every attempt replayed the same vendor-side key
    void id;
  });

  it('does not publish a retry before it is due', async () => {
    s.sandbox.chaos.configure(A, { down: true });
    s.sandbox.chaos.configure('sepa-rail-b', { down: true });
    await submitPayment();
    expect(await s.deliver()).toEqual(['RETRY']);
    expect(await s.relay.flush()).toBe(0); // 1s not elapsed
    expect(await s.deliver()).toEqual([]); // nothing new to handle
    s.relayClock.at = Date.now() + 1_500;
    expect(await s.relay.flush()).toBe(1);
  });

  it('one struggling command does not hold up others: the healthy one completes while the failing one waits', async () => {
    s.sandbox.chaos.configure(A, { failAfterCommit: 1000 });
    const failing = await submitPayment();
    const kyc = ((await s.intake.submitKyc(newKey('k'), kycBody('DE'))).body as { verification_id: string }).verification_id;
    const t0 = Date.now();
    expect(await s.deliver()).toEqual(['RETRY']);
    expect(Date.now() - t0).toBeLessThan(900);
    expect(await txn(kyc)).toMatchObject({ status: 'SUBMITTED' });
    expect(await txn(failing)).toMatchObject({ status: 'QUEUED' });
  });

  it('eventually resolves once the vendor recovers (the delayed copy is an ordinary command)', async () => {
    for (const v of [A, 'sepa-rail-b']) s.sandbox.chaos.configure(v, { down: true });
    const id = await submitPayment();
    expect(await s.deliver()).toEqual(['RETRY']);
    for (const v of [A, 'sepa-rail-b']) {
      s.sandbox.chaos.configure(v, { down: false });
      await s.breaker.reset(s.paymentCircuitKey(v, 'SEPA_INST'));
    }
    s.relayClock.at = Date.now() + 1_500;
    expect(await s.deliver()).toEqual([]);
    expect(await txn(id)).toMatchObject({ status: 'SUBMITTED' });
  });

  it('webhook worker: a webhook that beats our commit is retried later via the outbox, not by blocking', async () => {
    const req = PaymentTransferRequestSchema.parse({ idempotency_key: newKey(), ...paymentBody() });
    const { providerReference } = await s.registry.getPayment(A).initiateTransfer(req, { transferId: crypto.randomUUID() });
    await s.emit(A, providerReference, { status: 'ACSC' }, { occurredAt: new Date().toISOString() });

    const t0 = Date.now();
    expect(await s.deliverWebhooks()).toEqual([{ outcome: 'RETRY' }]);
    expect(Date.now() - t0).toBeLessThan(900);
    const [audit] = await s.db.select().from(webhookAuditLogs);
    expect(audit).toMatchObject({ status: 'RECEIVED', attempts: 1 });
    expect(await s.deliverWebhooks()).toEqual([]); // retry copy not yet due

    // our own commit lands, time passes → the same webhook is delivered again and applied
    const res = await s.intake.submitPayment(newKey('p'), paymentBody());
    const id = (res.body as { transfer_id: string }).transfer_id;
    await s.db.update(transactions).set({ status: 'SUBMITTED', providerUsed: A, providerReference, state: { transfer_id: id, idempotency_key: newKey(), rail: 'SEPA_INST', amount_minor_units: 12_500, currency: 'EUR', source_account: paymentBody().source_account, destination_account: paymentBody().destination_account, status: 'SUBMITTED', provider_used: A, provider_reference: providerReference, created_at: new Date().toISOString(), updated_at: new Date().toISOString() } }).where(eq(transactions.id, id));
    s.relayClock.at = Date.now() + 1_500;
    expect(await s.deliverWebhooks()).toEqual([{ outcome: 'APPLIED' }]);
    expect(await txn(id)).toMatchObject({ status: 'COMPLETED' });
  });
});

const created = () => s.sandbox.vendors[A]!.createdCount();

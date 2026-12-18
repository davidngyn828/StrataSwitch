import { eq } from 'drizzle-orm';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { outboxEvents } from '../../src/db/schema.js';
import { InMemoryBroker, OutboxRelay, enqueueOutbox } from '../../src/messaging/index.js';
import { startTestDb } from '../helpers/pg.js';

let t: Awaited<ReturnType<typeof startTestDb>>;
beforeAll(async () => void (t = await startTestDb()));
afterAll(() => t.close());
beforeEach(async () => void (await t.db.delete(outboxEvents)));

const stage = (topic: string, key: string, n: number) =>
  enqueueOutbox(t.db, ...Array.from({ length: n }, (_, i) => ({ aggregateType: 'x', aggregateId: key, topic, partitionKey: key, payload: { key, seq: i } })));

describe('transactional outbox', () => {
  it('rolls back staged messages together with the business write', async () => {
    await stage('t', 'kept', 1); // committed on its own
    await expect(
      t.db.transaction(async (tx) => {
        await enqueueOutbox(tx, { aggregateType: 'x', aggregateId: 'rolled-back', topic: 't', partitionKey: 'a', payload: {} });
        throw new Error('business failure');
      }),
    ).rejects.toThrow('business failure');
    const rows = await t.db.select().from(outboxEvents);
    expect(rows.map((r) => r.aggregateId)).toEqual(['kept']);
  });

  it('publishes in id order, marks rows PUBLISHED, and sends event_id as a header', async () => {
    const broker = new InMemoryBroker(1);
    await stage('t.one', 'a', 3);
    const relay = new OutboxRelay(t.db, broker.producer());
    expect(await relay.flush()).toBe(3);
    const msgs = broker.messages('t.one');
    expect(msgs.map((m) => JSON.parse(m.value).seq)).toEqual([0, 1, 2]);
    const rows = await t.db.select().from(outboxEvents);
    expect(rows.every((r) => r.status === 'PUBLISHED' && r.publishedAt)).toBe(true);
    expect(msgs.map((m) => m.headers.event_id).sort()).toEqual(rows.map((r) => r.eventId).sort());
  });

  it('does not republish what is already published', async () => {
    const broker = new InMemoryBroker(1);
    await stage('t', 'a', 2);
    const relay = new OutboxRelay(t.db, broker.producer());
    await relay.flush();
    expect((await relay.tick()).published).toBe(0);
    expect(broker.messages('t')).toHaveLength(2);
  });

  it('keeps messages PENDING when the broker is down, then delivers them in order after backoff', async () => {
    const broker = new InMemoryBroker(1);
    await stage('t', 'a', 3);
    let now = new Date(); // rows are stamped with the real clock, so start from it
    const relay = new OutboxRelay(t.db, broker.producer(), { now: () => now, baseBackoffMs: 1000 });

    broker.failNextSends = 2; // fast path + first slow-path send fail
    const r1 = await relay.tick();
    expect(r1).toMatchObject({ published: 0, failed: 1 });
    expect(broker.messages('t')).toHaveLength(0);
    const rows = await t.db.select().from(outboxEvents).orderBy(outboxEvents.id);
    expect(rows.map((r) => r.status)).toEqual(['PENDING', 'PENDING', 'PENDING']);
    expect(rows[0]).toMatchObject({ attempts: 1 });
    expect(rows[0]!.lastError).toMatch(/injected/);
    expect(rows[1]!.attempts).toBe(0); // later rows untouched: nothing publishes ahead of the head

    expect((await relay.tick()).published).toBe(0); // head is backing off
    now = new Date(now.getTime() + 1001);
    expect((await relay.tick()).published).toBe(3);
    expect(broker.messages('t').map((m) => JSON.parse(m.value).seq)).toEqual([0, 1, 2]);
  });

  it('a backing-off message only blocks its own key: other keys keep flowing', async () => {
    const broker = new InMemoryBroker(1);
    await stage('t', 'A', 2);
    await stage('t', 'B', 2);
    const now = new Date();
    const relay = new OutboxRelay(t.db, broker.producer(), { now: () => now, baseBackoffMs: 60_000 });
    // Make A's head fail: fast path fails, then slow path fails on A's first row (id order: A,A,B,B).
    broker.failNextSends = 2;
    await relay.tick();
    expect((await relay.tick()).published).toBe(2); // only B's two
    expect(broker.messages('t').map((m) => m.key)).toEqual(['B', 'B']);
  });

  it('parks a poison message as FAILED after maxAttempts so the queue keeps moving', async () => {
    const broker = new InMemoryBroker(1);
    await stage('t', 'a', 2);
    let now = new Date(); // rows are stamped with the real clock, so start from it
    const relay = new OutboxRelay(t.db, broker.producer(), { now: () => now, baseBackoffMs: 0, maxAttempts: 2 });
    broker.failNextSends = 4; // (fast + slow) × 2 ticks
    await relay.tick();
    now = new Date(now.getTime() + 1);
    await relay.tick();
    const [head, next] = await t.db.select().from(outboxEvents).orderBy(outboxEvents.id);
    expect(head).toMatchObject({ status: 'FAILED', attempts: 2 });
    expect(next!.status).toBe('PENDING');
    await relay.flush();
    expect((await t.db.select().from(outboxEvents).where(eq(outboxEvents.id, next!.id)))[0]!.status).toBe('PUBLISHED');
  });

  it('start()/stop() polls in the background', async () => {
    const broker = new InMemoryBroker(1);
    const relay = new OutboxRelay(t.db, broker.producer(), { pollIntervalMs: 10 });
    relay.start();
    await stage('t', 'a', 2);
    await new Promise((r) => setTimeout(r, 150));
    await relay.stop();
    expect(broker.messages('t')).toHaveLength(2);
  });
});

describe('InMemoryBroker contract', () => {
  it('keeps per-key order across partitions and redelivers on handler failure without losing order', async () => {
    const broker = new InMemoryBroker(3, 1);
    const seen: string[] = [];
    let failedOnce = false;
    const consumer = broker.consumer();
    await consumer.start({
      groupId: 'g', topics: ['t'],
      handler: async (m) => {
        if (m.value === 'a2' && !failedOnce) { failedOnce = true; throw new Error('boom'); }
        seen.push(m.value);
      },
    });
    const p = broker.producer();
    await p.send('t', ['a1', 'a2', 'a3'].map((v) => ({ key: 'A', value: v })));
    await p.send('t', ['b1', 'b2'].map((v) => ({ key: 'B', value: v })));
    await broker.drained();
    await consumer.stop();
    expect(seen.filter((v) => v.startsWith('a'))).toEqual(['a1', 'a2', 'a3']);
    expect(seen.filter((v) => v.startsWith('b'))).toEqual(['b1', 'b2']);
  });
});

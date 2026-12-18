import { eq } from 'drizzle-orm';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { idempotencyKeys } from '../../src/db/schema.js';
import { createRedis, IdempotencyService, stableStringify, WebhookDeduper, type Redis } from '../../src/engine/index.js';
import { startTestDb } from '../helpers/pg.js';
import { redisAvailable, startTestRedis, uniquePrefix, type TestRedis } from '../helpers/redis.js';

describe('stableStringify', () => {
  it('is independent of key order and ignores undefined', () => {
    expect(stableStringify({ b: 1, a: { d: [1, { z: 1, y: 2 }], c: undefined } })).toBe(stableStringify({ a: { c: undefined, d: [1, { y: 2, z: 1 }] }, b: 1 }));
    expect(stableStringify({ a: 1 })).not.toBe(stableStringify({ a: 2 }));
  });
});

describe('IdempotencyService (real Postgres via PGlite)', () => {
  let t: Awaited<ReturnType<typeof startTestDb>>;
  let now = new Date('2026-01-01T00:00:00Z');
  const svc = () => new IdempotencyService(t.db, { lockMs: 30_000, ttlMs: 3_600_000, now: () => now });
  const SCOPE = 'POST /v1/orchestrate/payments';

  beforeAll(async () => void (t = await startTestDb()));
  afterAll(() => t.close());
  beforeEach(async () => {
    now = new Date('2026-01-01T00:00:00Z');
    await t.db.delete(idempotencyKeys);
  });

  it('first call is NEW; after complete, retries replay the stored response', async () => {
    const s = svc();
    const first = await s.begin(SCOPE, 'k-1', { amount: 100 });
    expect(first.kind).toBe('NEW');
    if (first.kind !== 'NEW') return;
    await s.complete(first.id, { status: 202, body: { transfer_id: 'abc' } });

    expect(await s.begin(SCOPE, 'k-1', { amount: 100 })).toEqual({ kind: 'REPLAY', status: 202, body: { transfer_id: 'abc' }, transactionId: null });
  });

  it('treats a re-ordered but identical body as the same request', async () => {
    const s = svc();
    const first = await s.begin(SCOPE, 'k-2', { a: 1, b: { c: 2, d: 3 } });
    if (first.kind === 'NEW') await s.complete(first.id, { status: 200, body: {} });
    expect((await s.begin(SCOPE, 'k-2', { b: { d: 3, c: 2 }, a: 1 })).kind).toBe('REPLAY');
  });

  it('flags the same key with a different body as MISMATCH', async () => {
    const s = svc();
    await s.begin(SCOPE, 'k-3', { amount: 100 });
    expect((await s.begin(SCOPE, 'k-3', { amount: 999 })).kind).toBe('MISMATCH');
  });

  it('scopes keys per endpoint', async () => {
    const s = svc();
    expect((await s.begin('POST /a', 'same', {})).kind).toBe('NEW');
    expect((await s.begin('POST /b', 'same', {})).kind).toBe('NEW');
  });

  it('reports IN_FLIGHT while the first request holds the lock', async () => {
    const s = svc();
    await s.begin(SCOPE, 'k-4', { x: 1 });
    expect((await s.begin(SCOPE, 'k-4', { x: 1 })).kind).toBe('IN_FLIGHT');
  });

  it('lets exactly one of 10 concurrent identical requests proceed', async () => {
    const s = svc();
    const results = await Promise.all(Array.from({ length: 10 }, () => s.begin(SCOPE, 'k-5', { x: 1 })));
    expect(results.filter((r) => r.kind === 'NEW')).toHaveLength(1);
    expect(results.filter((r) => r.kind === 'IN_FLIGHT')).toHaveLength(9);
  });

  it('takes over a stale lock (crashed worker) — and only one contender wins', async () => {
    const s = svc();
    await s.begin(SCOPE, 'k-6', { x: 1 });
    now = new Date(now.getTime() + 31_000);
    const results = await Promise.all(Array.from({ length: 5 }, () => s.begin(SCOPE, 'k-6', { x: 1 })));
    expect(results.filter((r) => r.kind === 'NEW')).toHaveLength(1);
  });

  it('release() frees the key for a clean retry but never undoes a completed one', async () => {
    const s = svc();
    const a = await s.begin(SCOPE, 'k-7', { x: 1 });
    if (a.kind === 'NEW') await s.release(a.id);
    const b = await s.begin(SCOPE, 'k-7', { x: 1 });
    expect(b.kind).toBe('NEW');
    if (b.kind !== 'NEW') return;
    await s.complete(b.id, { status: 200, body: {} });
    await s.release(b.id);
    expect((await s.begin(SCOPE, 'k-7', { x: 1 })).kind).toBe('REPLAY');
  });

  it('forgets keys after their TTL', async () => {
    const s = svc();
    const a = await s.begin(SCOPE, 'k-8', { x: 1 });
    if (a.kind === 'NEW') await s.complete(a.id, { status: 200, body: {} });
    now = new Date(now.getTime() + 3_600_001);
    expect((await s.begin(SCOPE, 'k-8', { x: 2 })).kind).toBe('NEW'); // different body is fine once expired
    expect(await t.db.select().from(idempotencyKeys).where(eq(idempotencyKeys.key, 'k-8'))).toHaveLength(1);
  });
});

describe.skipIf(!redisAvailable)('WebhookDeduper', () => {
  let tr: TestRedis | null;
  let redis: Redis;
  beforeAll(async () => {
    tr = await startTestRedis();
    if (tr) redis = createRedis(tr.url);
  });
  afterAll(async () => {
    redis?.disconnect();
    await tr?.stop();
  });
  const make = (opts = {}) => new WebhookDeduper(redis, { prefix: uniquePrefix(), ...opts });

  it('prefers the vendor event id, falls back to a payload hash', () => {
    expect(WebhookDeduper.dedupKey('evt-1', 'body')).toBe('evt:evt-1');
    const h = WebhookDeduper.dedupKey(undefined, '{"a":1}');
    expect(h).toMatch(/^sha256:[0-9a-f]{64}$/);
    expect(WebhookDeduper.dedupKey(undefined, '{"a":1}')).toBe(h);
    expect(WebhookDeduper.dedupKey(undefined, '{"a":2}')).not.toBe(h);
  });

  it('five parallel deliveries of one webhook: exactly one is NEW', async () => {
    const d = make();
    const results = await Promise.all(Array.from({ length: 5 }, () => d.claim('sumsub', 'evt:1')));
    expect(results.filter((r) => r === 'NEW')).toHaveLength(1);
    expect(results.filter((r) => r === 'DUPLICATE')).toHaveLength(4);
  });

  it('stays DUPLICATE after markDone, and release cannot undo a finished event', async () => {
    const d = make();
    await d.claim('sumsub', 'evt:2');
    await d.markDone('sumsub', 'evt:2');
    await d.release('sumsub', 'evt:2');
    expect(await d.claim('sumsub', 'evt:2')).toBe('DUPLICATE');
  });

  it('release() after a failure lets the vendor retry be processed', async () => {
    const d = make();
    await d.claim('sumsub', 'evt:3');
    await d.release('sumsub', 'evt:3');
    expect(await d.claim('sumsub', 'evt:3')).toBe('NEW');
  });

  it('a dead claimer does not block forever (processing TTL)', async () => {
    const d = make({ processingTtlMs: 100 });
    await d.claim('sumsub', 'evt:4');
    await new Promise((r) => setTimeout(r, 150));
    expect(await d.claim('sumsub', 'evt:4')).toBe('NEW');
  });

  it('namespaces by provider', async () => {
    const d = make();
    await d.claim('sumsub', 'evt:5');
    expect(await d.claim('onfido', 'evt:5')).toBe('NEW');
  });
});

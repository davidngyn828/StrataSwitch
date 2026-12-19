import { describe, expect, it } from 'vitest';
import type { KycStatus, PaymentStatus } from '../../src/canonical/index.js';
import { decideKyc, decidePayment, isStale } from '../../src/engine/transitions.js';

const ok = (d: { apply: boolean }) => d.apply;

describe('payment transitions', () => {
  it.each<[PaymentStatus, PaymentStatus, boolean]>([
    ['SUBMITTED', 'PENDING', true], ['SUBMITTED', 'SETTLED', true], ['SUBMITTED', 'FAILED', true],
    ['PENDING', 'SETTLED', true], ['PENDING', 'FAILED', true], ['SETTLED', 'RETURNED', true],
    ['PENDING', 'SUBMITTED', false], ['SETTLED', 'PENDING', false], ['SETTLED', 'FAILED', false],
    ['FAILED', 'SETTLED', false], ['FAILED', 'PENDING', false], ['RETURNED', 'SETTLED', false],
    ['SETTLED', 'SETTLED', false], ['PENDING', 'PENDING', false],
  ])('%s → %s applies=%s', (from, to, expected) => {
    expect(ok(decidePayment(from, to))).toBe(expected);
  });

  it('explains why', () => {
    expect(decidePayment('SETTLED', 'FAILED')).toEqual({ apply: false, reason: 'SETTLED may only become RETURNED, not FAILED' });
  });
});

describe('KYC transitions', () => {
  it.each<[KycStatus, KycStatus, boolean]>([
    ['PENDING', 'IN_REVIEW', true], ['PENDING', 'APPROVED', true], ['IN_REVIEW', 'ACTION_REQUIRED', true],
    ['ACTION_REQUIRED', 'IN_REVIEW', true], ['IN_REVIEW', 'REJECTED', true],
    ['APPROVED', 'IN_REVIEW', false], ['REJECTED', 'APPROVED', false], ['IN_REVIEW', 'PENDING', false],
    ['IN_REVIEW', 'IN_REVIEW', false],
    ['FAILED', 'APPROVED', false], ['FAILED', 'IN_REVIEW', false], ['PENDING', 'FAILED', true],
  ])('%s → %s applies=%s', (from, to, expected) => {
    expect(ok(decideKyc(from, to))).toBe(expected);
  });
});

describe('isStale', () => {
  it('compares vendor timestamps only, and treats equal as fresh', () => {
    const last = new Date('2026-01-01T00:00:10Z');
    expect(isStale('2026-01-01T00:00:09Z', last)).toBe(true);
    expect(isStale('2026-01-01T00:00:10Z', last)).toBe(false);
    expect(isStale('2026-01-01T00:00:11Z', last)).toBe(false);
    expect(isStale('2020-01-01T00:00:00Z', null)).toBe(false);
  });
});

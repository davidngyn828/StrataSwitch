import type { KycStatus, PaymentStatus } from '../canonical/index.js';

export type Decision = { apply: true } | { apply: false; reason: string };

const PAYMENT_RANK: Record<PaymentStatus, number> = { QUEUED: 0, SUBMITTED: 1, PENDING: 2, SETTLED: 3, FAILED: 3, RETURNED: 4 };

/**
 * Vendors send webhooks late, twice and out of order. A transfer only ever moves forward:
 * SUBMITTED → PENDING → SETTLED | FAILED, and SETTLED → RETURNED is the single legal "reversal".
 */
export function decidePayment(from: PaymentStatus, to: PaymentStatus): Decision {
  if (from === to) return { apply: false, reason: `no change (${to})` };
  if (from === 'FAILED' || from === 'RETURNED') return { apply: false, reason: `${from} is final` };
  if (from === 'SETTLED') return to === 'RETURNED' ? { apply: true } : { apply: false, reason: `SETTLED may only become RETURNED, not ${to}` };
  if (PAYMENT_RANK[to] < PAYMENT_RANK[from]) return { apply: false, reason: `${to} is behind ${from}` };
  return { apply: true };
}

const KYC_FINAL: readonly KycStatus[] = ['APPROVED', 'REJECTED', 'FAILED'];

/** KYC may bounce between IN_REVIEW and ACTION_REQUIRED (resubmissions) but never un-decides or returns to PENDING. */
export function decideKyc(from: KycStatus, to: KycStatus): Decision {
  if (from === to) return { apply: false, reason: `no change (${to})` };
  if (KYC_FINAL.includes(from)) return { apply: false, reason: `${from} is final` };
  if (to === 'PENDING') return { apply: false, reason: 'PENDING is behind current status' };
  return { apply: true };
}

/** Vendor timestamps are the only clock we trust for ordering vendor events. */
export function isStale(eventOccurredAt: string, lastEventAt: Date | null): boolean {
  return lastEventAt !== null && Date.parse(eventOccurredAt) < lastEventAt.getTime();
}

import type { KycStatus, PaymentStatus } from '../canonical/index.js';
import type { Transaction } from '../db/schema.js';

type TxnStatus = Transaction['status'];

/** Canonical payment status → our coarse transaction lifecycle. */
export const PAYMENT_TXN_STATUS: Record<PaymentStatus, TxnStatus> = {
  QUEUED: 'QUEUED', SUBMITTED: 'SUBMITTED', PENDING: 'PENDING', SETTLED: 'COMPLETED', FAILED: 'FAILED', RETURNED: 'FAILED',
};

export const KYC_TXN_STATUS: Record<KycStatus, TxnStatus> = {
  PENDING: 'SUBMITTED', IN_REVIEW: 'PENDING', ACTION_REQUIRED: 'PENDING', APPROVED: 'COMPLETED', REJECTED: 'COMPLETED', FAILED: 'FAILED',
};

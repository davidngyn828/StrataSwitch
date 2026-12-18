import { randomUUID } from 'node:crypto';
import { and, eq } from 'drizzle-orm';
import { ZodError } from 'zod';
import {
  InitiateVerificationRequestSchema,
  PaymentTransferRequestSchema,
} from '../canonical/index.js';
import { transactions } from '../db/schema.js';
import { COMMAND_TOPICS } from '../messaging/topics.js';
import { enqueueOutbox } from '../messaging/outbox.js';
import type { AnyPgDb, IdempotencyService } from './idempotency.service.js';

export interface IntakeResponse {
  status: number;
  body: unknown;
  /** True when this is a stored response being replayed. */
  replay?: boolean;
}

export const SCOPES = {
  payment: 'POST /v1/orchestrate/payments',
  kyc: 'POST /v1/orchestrate/kyc',
} as const;

const bad = (status: number, error: string, extra: object = {}): IntakeResponse => ({ status, body: { error, ...extra } });

/**
 * Flow 1, steps 1–2: validate → idempotency → persist the intent (QUEUED) + stage the command in the
 * outbox + store the idempotent response, all in ONE database transaction. Nothing is sent to a
 * vendor here; the outbound worker does that after the relay publishes the command.
 */
export class CommandIntake {
  constructor(private readonly db: AnyPgDb, private readonly idempotency: IdempotencyService) {}

  submitPayment(idempotencyKey: string | undefined, body: unknown): Promise<IntakeResponse> {
    return this.submit('PAYMENT', SCOPES.payment, idempotencyKey, body);
  }

  submitKyc(idempotencyKey: string | undefined, body: unknown): Promise<IntakeResponse> {
    return this.submit('KYC', SCOPES.kyc, idempotencyKey, body);
  }

  private async submit(domain: 'PAYMENT' | 'KYC', scope: string, key: string | undefined, raw: unknown): Promise<IntakeResponse> {
    if (!key) return bad(400, 'missing_idempotency_key', { message: 'X-Idempotency-Key header is required' });
    if (typeof raw !== 'object' || raw === null || Array.isArray(raw)) return bad(400, 'invalid_request', { message: 'JSON object body required' });

    const withKey = { ...(raw as Record<string, unknown>) };
    if (withKey.idempotency_key !== undefined && withKey.idempotency_key !== key) {
      return bad(400, 'idempotency_key_mismatch', { message: 'body idempotency_key differs from X-Idempotency-Key' });
    }
    withKey.idempotency_key = key;

    // Validate BEFORE claiming the key so malformed requests never burn it.
    let request;
    try {
      request = domain === 'PAYMENT' ? PaymentTransferRequestSchema.parse(withKey) : InitiateVerificationRequestSchema.parse(withKey);
    } catch (err) {
      if (err instanceof ZodError) return bad(400, 'invalid_request', { issues: err.issues.map((i) => ({ path: i.path.join('.'), message: i.message })) });
      throw err;
    }

    const begun = await this.idempotency.begin(scope, key, request);
    switch (begun.kind) {
      case 'REPLAY':
        return { status: begun.status, body: begun.body, replay: true };
      case 'IN_FLIGHT':
        return bad(409, 'request_in_flight', { message: 'a request with this key is still being processed; retry shortly' });
      case 'MISMATCH':
        return bad(422, 'idempotency_key_reused', { message: 'this key was already used with a different request body' });
      case 'NEW':
        break;
    }

    try {
      return await this.db.transaction(async (tx) => {
        const id = randomUUID();
        const entityId = domain === 'PAYMENT' ? id : (request as { applicant: { external_user_id: string } }).applicant.external_user_id;
        const [created] = await tx
          .insert(transactions)
          .values({ id, domain, entityId, idempotencyKey: key, status: 'QUEUED', request })
          .onConflictDoNothing({ target: [transactions.domain, transactions.idempotencyKey] })
          .returning({ id: transactions.id, status: transactions.status });

        let txnId: string = id;
        let status: string = 'QUEUED';
        if (created) {
          await enqueueOutbox(tx, {
            aggregateType: `transaction.${domain.toLowerCase()}`,
            aggregateId: id,
            topic: domain === 'PAYMENT' ? COMMAND_TOPICS.payments : COMMAND_TOPICS.kyc,
            partitionKey: entityId,
            payload: { transaction_id: id, domain },
            headers: { domain },
          });
        } else {
          // Idempotency lock was taken over after a crash that had already persisted the intent.
          const [existing] = await tx.select().from(transactions).where(and(eq(transactions.domain, domain), eq(transactions.idempotencyKey, key)));
          txnId = existing!.id;
          status = existing!.status;
        }

        const response = {
          status: 202,
          body: domain === 'PAYMENT' ? { transfer_id: txnId, status, idempotency_key: key } : { verification_id: txnId, status, idempotency_key: key },
        };
        await this.idempotency.complete(begun.id, response, tx);
        return response;
      });
    } catch (err) {
      await this.idempotency.release(begun.id).catch(() => {}); // nothing committed → let the client retry cleanly
      throw err;
    }
  }
}

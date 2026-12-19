import { outboxEvents } from '../db/schema.js';
import type { AnyPgDb } from '../engine/idempotency.service.js';

export type { AnyPgDb };

export interface OutboxMessage {
  aggregateType: string;
  aggregateId: string;
  topic: string;
  /** Kafka key: same key → same partition → ordered. */
  partitionKey: string;
  payload: unknown;
  headers?: Record<string, string>;
  /** Hold back publication until then (delayed retry). Later messages with the same topic+key wait behind it, preserving order. */
  availableAt?: Date;
}

/**
 * Stage a message for publication. MUST be called with the same transaction handle as the state
 * change it describes: that is what makes "DB write + publish" atomic.
 */
export async function enqueueOutbox(tx: AnyPgDb, ...messages: OutboxMessage[]): Promise<void> {
  if (!messages.length) return;
  await tx.insert(outboxEvents).values(
    messages.map((m) => ({
      aggregateType: m.aggregateType,
      aggregateId: m.aggregateId,
      topic: m.topic,
      partitionKey: m.partitionKey,
      payload: m.payload,
      headers: m.headers ?? {},
      ...(m.availableAt ? { nextAttemptAt: m.availableAt } : {}),
    })),
  );
}

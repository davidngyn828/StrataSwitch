import type { FastifyInstance } from 'fastify';

export interface EmitWebhookOptions {
  callbackUrl: string;
  /** Vendor's own resource id (applicant id / check id / payment id). */
  reference: string;
  /** Vendor-native fields merged into the resource before the webhook is sent. */
  state?: Record<string, unknown>;
  /** Reuse an id across calls to simulate vendor retries of one event. */
  eventId?: string;
  occurredAt?: string;
  copies: number;
}

export interface MockVendor {
  readonly id: string;
  register(app: FastifyInstance): void;
  reset(): void;
  /** Resources actually created vendor-side (idempotent replays don't count). */
  createdCount(): number;
  /** Throws if `reference` is unknown. Returns HTTP status of each delivery. */
  emitWebhook(opts: EmitWebhookOptions): Promise<number[]>;
}

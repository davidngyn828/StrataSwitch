import { sql } from 'drizzle-orm';
import {
  boolean,
  index,
  integer,
  jsonb,
  pgEnum,
  pgTable,
  text,
  timestamp,
  uniqueIndex,
  uuid,
  bigint,
} from 'drizzle-orm/pg-core';

const createdAt = () => timestamp('created_at', { withTimezone: true }).notNull().defaultNow();
const updatedAt = () =>
  timestamp('updated_at', { withTimezone: true }).notNull().defaultNow().$onUpdate(() => new Date());

export const domainEnum = pgEnum('domain', ['KYC', 'PAYMENT', 'CARD']);
export const transactionStatusEnum = pgEnum('transaction_status', [
  'QUEUED',
  'SUBMITTED',
  'PENDING',
  'COMPLETED',
  'FAILED',
  /** An ambiguous provider outcome we could not resolve: needs a human/reconciliation job. */
  'NEEDS_RECONCILIATION',
]);
export const outboxStatusEnum = pgEnum('outbox_status', ['PENDING', 'PUBLISHED', 'FAILED']);
export const webhookStatusEnum = pgEnum('webhook_status', [
  'RECEIVED',
  'PUBLISHED',
  'NORMALIZED',
  'DUPLICATE',
  'REJECTED',
  'DLQ',
]);
export const idempotencyStatusEnum = pgEnum('idempotency_status', ['IN_PROGRESS', 'COMPLETED']);

/**
 * One row per orchestrated command (KYC check, transfer, ...). Holds the canonical request
 * and the provider decision trail. `entity_id` is the Kafka partition key.
 */
export const transactions = pgTable(
  'transactions',
  {
    id: uuid('id').primaryKey().defaultRandom(),
    domain: domainEnum('domain').notNull(),
    entityId: text('entity_id').notNull(),
    idempotencyKey: text('idempotency_key').notNull(),
    status: transactionStatusEnum('status').notNull().default('QUEUED'),
    /** Canonical (vendor-agnostic) request as accepted from Fintech Core. */
    request: jsonb('request').notNull(),
    /** Latest canonical state, e.g. PaymentTransfer / IdentityVerification. */
    state: jsonb('state'),
    providerUsed: text('provider_used'),
    providerReference: text('provider_reference'),
    /** Ordered log of {provider, outcome, at, reason} incl. fallbacks, for audit. */
    providerAttempts: jsonb('provider_attempts').notNull().default(sql`'[]'::jsonb`),
    failureCode: text('failure_code'),
    /** Optimistic concurrency guard: writers update `where version = <read version>`. */
    version: integer('version').notNull().default(0),
    /** Vendor `occurred_at` of the newest applied webhook; older events are stale (out of order). */
    lastEventAt: timestamp('last_event_at', { withTimezone: true }),
    createdAt: createdAt(),
    updatedAt: updatedAt(),
  },
  (t) => [
    uniqueIndex('transactions_domain_idem_uq').on(t.domain, t.idempotencyKey),
    index('transactions_entity_idx').on(t.domain, t.entityId),
    index('transactions_provider_ref_idx').on(t.providerUsed, t.providerReference),
    index('transactions_status_idx').on(t.status),
  ],
);

/**
 * Transactional outbox: written in the same DB transaction as the state change, then relayed
 * to Kafka by a poller (`FOR UPDATE SKIP LOCKED`). Gives atomic DB write + publish.
 */
export const outboxEvents = pgTable(
  'outbox_events',
  {
    /** Monotonic: relay publishes in id order, preserving per-key ordering. */
    id: bigint('id', { mode: 'number' }).primaryKey().generatedAlwaysAsIdentity(),
    eventId: uuid('event_id').notNull().defaultRandom(),
    aggregateType: text('aggregate_type').notNull(),
    aggregateId: text('aggregate_id').notNull(),
    topic: text('topic').notNull(),
    partitionKey: text('partition_key').notNull(),
    payload: jsonb('payload').notNull(),
    headers: jsonb('headers').notNull().default(sql`'{}'::jsonb`),
    status: outboxStatusEnum('status').notNull().default('PENDING'),
    attempts: integer('attempts').notNull().default(0),
    lastError: text('last_error'),
    nextAttemptAt: timestamp('next_attempt_at', { withTimezone: true }).notNull().defaultNow(),
    createdAt: createdAt(),
    publishedAt: timestamp('published_at', { withTimezone: true }),
  },
  (t) => [
    uniqueIndex('outbox_event_id_uq').on(t.eventId),
    // Relay scans only unpublished rows.
    index('outbox_pending_idx').on(t.nextAttemptAt, t.id).where(sql`${t.status} = 'PENDING'`),
  ],
);

/**
 * Runtime-editable routing rules (hot-swap with no deploy). Evaluated by ascending `priority`.
 * `conditions` is a rule predicate (country, rail, amount range, ...); `targets` is the
 * weighted canary split; `fallbackChain` is the ordered pre-execution fallback list.
 */
export const routingPolicies = pgTable(
  'routing_policies',
  {
    id: uuid('id').primaryKey().defaultRandom(),
    name: text('name').notNull(),
    domain: domainEnum('domain').notNull(),
    priority: integer('priority').notNull(),
    enabled: boolean('enabled').notNull().default(true),
    /** e.g. {"country":["DE","FR"],"rail":"SEPA_INST","amount_minor_units":{"lt":10000000}} */
    conditions: jsonb('conditions').notNull().default(sql`'{}'::jsonb`),
    /** e.g. [{"provider":"sumsub","weight":95},{"provider":"onfido","weight":5}] */
    targets: jsonb('targets').notNull(),
    /** e.g. ["onfido"] tried in order after the selected target. */
    fallbackChain: jsonb('fallback_chain').notNull().default(sql`'[]'::jsonb`),
    /** Bumped on every change so workers can cache and cheaply detect updates. */
    version: integer('version').notNull().default(1),
    updatedBy: text('updated_by'),
    createdAt: createdAt(),
    updatedAt: updatedAt(),
  },
  (t) => [
    uniqueIndex('routing_policies_name_uq').on(t.domain, t.name),
    index('routing_policies_eval_idx').on(t.domain, t.priority).where(sql`${t.enabled}`),
  ],
);

/** Immutable archive of every inbound vendor webhook (valid or not) plus dedup record. */
export const webhookAuditLogs = pgTable(
  'webhook_audit_logs',
  {
    id: uuid('id').primaryKey().defaultRandom(),
    providerId: text('provider_id').notNull(),
    /** Vendor event id when present, else sha256 of the raw body. */
    dedupKey: text('dedup_key').notNull(),
    externalEventId: text('external_event_id'),
    payloadHash: text('payload_hash').notNull(),
    headers: jsonb('headers').notNull(),
    /** Exact bytes as text; signatures are verified/replayed against this. */
    rawBody: text('raw_body').notNull(),
    signatureValid: boolean('signature_valid').notNull(),
    status: webhookStatusEnum('status').notNull().default('RECEIVED'),
    error: text('error'),
    /** Failed normalisation attempts so far (transient failures retry, then DLQ). */
    attempts: integer('attempts').notNull().default(0),
    /** Our record this webhook was applied to, once known. */
    transactionId: uuid('transaction_id'),
    duplicateCount: integer('duplicate_count').notNull().default(0),
    receivedAt: timestamp('received_at', { withTimezone: true }).notNull().defaultNow(),
    processedAt: timestamp('processed_at', { withTimezone: true }),
  },
  (t) => [
    // Only valid-signature deliveries claim a dedup slot, so forged requests can't
    // block the genuine event; rejected ones are archived without a slot.
    uniqueIndex('webhook_dedup_uq').on(t.providerId, t.dedupKey).where(sql`${t.signatureValid}`),
    index('webhook_status_idx').on(t.status, t.receivedAt),
  ],
);

/**
 * Idempotency for inbound API commands (`X-Idempotency-Key`). `requestHash` detects the same
 * key reused with a different body (→ 422); `lockedUntil` guards concurrent in-flight retries.
 */
export const idempotencyKeys = pgTable(
  'idempotency_keys',
  {
    id: uuid('id').primaryKey().defaultRandom(),
    scope: text('scope').notNull(), // e.g. "POST /v1/orchestrate/payments"
    key: text('key').notNull(),
    requestHash: text('request_hash').notNull(),
    status: idempotencyStatusEnum('status').notNull().default('IN_PROGRESS'),
    responseStatus: integer('response_status'),
    responseBody: jsonb('response_body'),
    transactionId: uuid('transaction_id').references(() => transactions.id),
    lockedUntil: timestamp('locked_until', { withTimezone: true }),
    expiresAt: timestamp('expires_at', { withTimezone: true })
      .notNull()
      .default(sql`now() + interval '24 hours'`),
    createdAt: createdAt(),
  },
  (t) => [
    uniqueIndex('idempotency_scope_key_uq').on(t.scope, t.key),
    index('idempotency_expires_idx').on(t.expiresAt),
  ],
);

export type Transaction = typeof transactions.$inferSelect;
export type NewTransaction = typeof transactions.$inferInsert;
export type OutboxEvent = typeof outboxEvents.$inferSelect;
export type NewOutboxEvent = typeof outboxEvents.$inferInsert;
export type RoutingPolicy = typeof routingPolicies.$inferSelect;
export type NewRoutingPolicy = typeof routingPolicies.$inferInsert;
export type WebhookAuditLog = typeof webhookAuditLogs.$inferSelect;
export type NewWebhookAuditLog = typeof webhookAuditLogs.$inferInsert;
export type IdempotencyKey = typeof idempotencyKeys.$inferSelect;
export type NewIdempotencyKey = typeof idempotencyKeys.$inferInsert;

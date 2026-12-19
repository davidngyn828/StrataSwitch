# StrataSwitch

Event-driven provider abstraction & multi-rail orchestration engine. Keeps vendor schemas,
webhooks, rate limits and outages out of Fintech Core business logic.

## Status

- [x] **Milestone 1** – infrastructure, DB schema, canonical contracts
- [x] **Milestone 2** – provider adapters & chaos sandbox
- [x] **Milestone 3** – circuit breaker, rate limiter, idempotency
- [x] **Milestone 4** – outbox relay, orchestrator, router
- [x] **Milestone 5** – webhook ingestion, normalisation, DLQ
- [x] **Milestone 6** – zero-downtime route switch, failover & chaos integration tests

## Quick start

```bash
cp .env.example .env
npm install
npm run infra:up        # Postgres :5432, Redis :6379, Redpanda :19092, Console :8080
npm run db:migrate      # applies ./drizzle migrations
npm run db:seed         # starter routing policies
npm run sandbox         # mock vendors on :4010 (separate terminal)
npm run dev             # Fastify on :3000: /health, /ready, POST /v1/orchestrate/{payments,kyc}
npm run worker          # outbox relay + outbound worker (needs Kafka from infra:up)
```

```bash
npm test                # all tests (spawns a throwaway local redis-server; set TEST_REDIS_URL to use another)
npm run typecheck
npm run sandbox         # mock vendors + chaos API on :4010 (no Docker needed)
npm run db:generate     # after editing src/db/schema.ts
```

## Layout

| Path | Purpose |
| --- | --- |
| `src/canonical/` | Zod canonical models: KYC, payments, event envelope, topic names |
| `src/db/schema.ts` | Drizzle tables: `transactions`, `outbox_events`, `routing_policies`, `webhook_audit_logs`, `idempotency_keys` |
| `src/adapters/` | `IKycProvider` / `IPaymentRailProvider`, capability matrix, `ProviderError` classification, registry; Sumsub, Onfido, SEPA rail A, USDC/Solana adapters |
| `src/engine/` | Redis-backed `CircuitBreaker` and `TokenBucketRateLimiter` (atomic Lua), Postgres `IdempotencyService`, Redis `WebhookDeduper` |
| `src/messaging/` | `MessageBroker` contract with Kafka and in-memory implementations, transactional outbox + relay, `OutboundWorker` |
| `src/sandbox/` | Mock vendors with chaos injection and signed webhook emission |
| `src/config/env.ts` | Validated environment |
| `src/api/app.ts` | Fastify app factory (health/readiness for now) |

## Design notes

- Money is always integer minor units; rail/currency/destination compatibility is validated in the canonical schema (`RAIL_RULES`).
- `CanonicalEvent` is a discriminated union; `entity_id` is the Kafka partition key to preserve per-entity ordering.
- `webhook_audit_logs` has a partial unique index on `(provider_id, dedup_key)` for valid-signature deliveries only, so forged requests can't pre-empt a genuine event.
- `outbox_events` uses an identity id so the relay publishes in insert order.
- Card issuing (`CardProgram`) is specified but deferred; it is not part of Milestone 1.

## Adapters & failure semantics

Every adapter failure is a `ProviderError` with `kind`, `preExecution`, `safeToFallback`, `isHealthFailure`:

| Failure | preExecution | safeToFallback (payments) | safeToFallback (KYC) |
| --- | --- | --- | --- |
| connection refused | yes | yes | yes |
| 429 / 503 | yes | yes | yes |
| timeout, 500, bad response | **no** (ambiguous) | **no** | yes |
| vendor 4xx | – | no | no |

Money movement may only fail over to a *different* provider when `safeToFallback` is true; ambiguous
outcomes must be reconciled (`getTransfer`) or retried on the **same** vendor, which dedups on the
idempotency key. A vendor 4xx is not a health failure and must not trip a circuit breaker.

## Chaos sandbox (`npm run sandbox`)

```bash
curl -XPUT localhost:4010/__chaos/sepa-rail-a -H 'content-type: application/json' \
  -d '{"failNext":5,"failStatus":500}'          # also: down, latencyMs, errorRate, rateLimitPerSec,
                                                #       failAfterCommit, extraWebhookCopies
curl -XPOST localhost:4010/__sandbox/sepa-rail-a/webhooks -H 'content-type: application/json' \
  -d '{"callback_url":"http://localhost:3000/webhooks/inbound/sepa-rail-a","reference":"sct_…","state":{"status":"ACSC"},"copies":5}'
curl localhost:4010/__chaos/sepa-rail-a         # config, request counters, resources created
curl -XDELETE localhost:4010/__chaos            # reset everything
```

Vendors: `sumsub`, `onfido`, `sepa-rail-a`, `crypto-usdc`. `state` is in each vendor's own vocabulary.

## Resilience primitives (`src/engine/`)

- **Circuit breaker** per `provider:rail`: rolling 10s window (error rate and optional p95 latency) → `OPEN` →
  after cooldown `HALF_OPEN` (≈5% sampled probes, plus a guaranteed probe per interval so low traffic still
  recovers) → `CLOSED` after N probe successes. `execute(key, fn)` throws `ProviderError(CIRCUIT_OPEN)`,
  which is pre-execution and so always fallback-safe. Vendor 4xx and our own exceptions never count against
  it. Operator `FORCE_OPEN` / `FORCE_CLOSED` overrides are built in for the admin API.
- **Token bucket** per vendor, sized from the capability matrix; `tryAcquire` never waits, `acquire` throttles
  up to `maxWaitMs`, then returns false so the caller can shift to a secondary provider instead of eating a 429.
- **Idempotency**: `IdempotencyService` (API commands, Postgres) returns `NEW | REPLAY | IN_FLIGHT | MISMATCH`
  and recovers from crashed workers by lock expiry. `WebhookDeduper` (Redis) does claim → done / release.
- Redis time-based logic takes `now` from the caller (injectable); workers need roughly synchronised clocks.

## Orchestration (Flow 1)

```
POST /v1/orchestrate/payments  (X-Idempotency-Key)
  └─ ONE DB transaction: transaction(QUEUED) + outbox command + stored idempotent response  → 202
outbox relay ──► commands.payments.outbound (key = transfer id)
  └─ OutboundWorker: route → rate limit → circuit breaker → adapter → (fallback)
       └─ ONE DB transaction: outcome + outbox canonical event ──► core.events.payment
```

**Routing** (`routing_policies`, editable at runtime): first matching policy by priority with at least one
eligible provider wins. Eligible = registered, capable of the exact request, circuit not hard-open. Order =
weighted canary pick (sticky per idempotency key), other live targets, then `fallback_chain`. `weight: 0`
drains a provider; `100 → 0` is a hot swap (changes are visible after `DbPolicyStore` TTL, 1s, or `invalidate()`).

**Why a payment can't be sent twice**
- Fallback to a *different* provider only after failures that prove the vendor did not act (refused, 429, 503, open circuit, no local rate-limit token).
- An `IN_FLIGHT` attempt is persisted *before* each vendor call. After a crash, or an ambiguous result (timeout, 5xx), the redelivered command is **pinned to that vendor** (which dedups on the idempotency key) and never fails over.
- Still ambiguous after `maxRounds`: status `NEEDS_RECONCILIATION`, no event: a human/reconciliation job decides.
- KYC is retry-safe, so it may fail over on any non-4xx error.

**Open circuits** are an outage, not "unsupported": the command is retried (backoff), and only after `maxRounds`
fails with `RAIL_UNAVAILABLE`. "No capable provider" fails immediately with `UNSUPPORTED_CORRIDOR`.

**Delivery guarantees**: at-least-once everywhere. The relay publishes under a single advisory lock, blocks a
key behind its own backing-off message, and sends `event_id` as a header for consumer-side dedup.

**Known gaps (deliberate, see Milestone 5/6)**
- ~~Canonical KYC has no failure status~~ — added: `FAILED` (see below).
- ~~`NEEDS_RECONCILIATION` has no event or job~~ — added (see *Reconciliation* below).
- ~~Retry backoff sleeps inside the handler~~ — fixed: retries are delayed outbox messages (see *Retries* below).
- `KafkaBroker` / `npm run worker` are not covered by automated tests (no Docker here); everything else runs against the in-memory broker.

## Webhooks (Flow 2)

`POST /webhooks/inbound/:provider` → verify signature on the **raw bytes** → dedup → archive + stage → `202`.
Vendors must get a fast answer; all real work happens asynchronously.

1. **Verify**: forged/unsigned requests get `401` and are archived as `REJECTED` (secrets in headers redacted). They never claim a dedup slot.
2. **Dedup**: Redis `SET NX` on the vendor event id (Onfido has none → payload hash), backed by a partial unique index in Postgres (`signature_valid`), so a Redis outage or flush cannot cause double processing. Duplicates get `200`.
3. **Archive + stage** in one transaction: `webhook_audit_logs` row plus an outbox message on `webhooks.raw.<provider>`, partitioned by the vendor reference (per-entity ordering).
4. **`WebhookWorker`** looks up the transaction by `(provider, reference)`, normalises through the adapter, then applies transition rules (`src/engine/transitions.ts`): terminal states are final (`SETTLED` may only become `RETURNED`), nothing regresses, and events older than the last applied **vendor** timestamp are ignored. The update is an optimistic-locked write that also stages the canonical event on `core.events.*`.
5. **Failures**: a webhook that beats our own commit is retried (transient); malformed/mismatched ones go straight to the DLQ; transient failures dead-letter after `maxAttempts` (5). Dead letters keep the raw payload.

**Operator API** (requires `ADMIN_API_KEY`, sent as `x-admin-key`): `GET /admin/dlq?provider=&limit=` and `POST /admin/dlq/replay` with `{ids?, provider?, limit?}` (at least one filter required). Replay is safe: normalisation is idempotent.

## Control plane (hot-swap & circuits)

All under `x-admin-key`:

| Endpoint | Purpose |
|---|---|
| `GET /admin/routes?domain=` | list routing policies |
| `PATCH /admin/routes` | change `targets`, `fallback_chain`, `conditions`, `enabled`, `priority` of one policy `{domain, name, ...}`; optional `expected_version` → `409` on a lost race. Unknown providers / bad weights → `400` and nothing changes |
| `GET /admin/circuits/:key` | breaker snapshot; `key` is `<provider>:KYC` or `<provider>:<RAIL>` |
| `PUT /admin/circuits/:key` | `{override: "FORCE_OPEN" \| "FORCE_CLOSED" \| null}` |

**Zero-downtime switch**: `PATCH` is one atomic `UPDATE` (version bumped). Routing reads policies per command (1s TTL cache, dropped immediately on the instance that handled the PATCH), so no restart or drain is needed. Commands accepted earlier but not yet processed follow the new policy; a command already in flight at a vendor stays pinned to it (never double-submits). Example – move all EU KYC from Sumsub to Onfido:

```
curl -X PATCH :3000/admin/routes -H "x-admin-key: $KEY" -H 'content-type: application/json' \
  -d '{"domain":"KYC","name":"eu-kyc","targets":[{"provider":"onfido","weight":100}],"fallback_chain":[]}'
```

Note: a target's other weighted targets are *alternates* the router may spill to when the selected one is rate-limited or its circuit is open.

`tests/integration/failover.test.ts` proves: 5 failures trip a breaker and the 6th request goes to the fallback untouched; 5 parallel identical webhooks (even redelivered concurrently to the worker) change state once; a mid-flight Sumsub→Onfido flip under 60 concurrent requests drops none.

## KYC outcomes: `REJECTED` vs `FAILED`

`REJECTED` is a decision about the person (or a country we cannot serve: `UNSUPPORTED_COUNTRY`). `FAILED` means the verification **could not be carried out** and says nothing about the person; Core may submit a new request. Both are terminal and emit `kyc.updated`.

| `failure_code` (required iff `FAILED`) | Meaning |
|---|---|
| `PROVIDER_UNAVAILABLE` | every capable vendor was down / rate limited / circuit-open for the whole retry budget |
| `REQUEST_REJECTED` | a vendor refused the request itself (4xx); retrying the same input will not help |

## Reconciliation (`NEEDS_RECONCILIATION`)

A payment/verification is parked when a vendor **may have executed it but we never saw the answer** (timeouts / 5xx for the whole retry budget). Guessing either way is unsafe (fail it and the money may have moved; send it elsewhere and it may be paid twice), so a job resolves it:

1. **Alert once** on `ops.reconciliation` (`reconciliation.required`). Nothing is sent to Core's canonical stream while the outcome is unknown.
2. **Sweep** (`ReconciliationService.sweep`, every 30s in `npm run worker`, safe on many instances): after a backoff (1m, 2m, 4m… capped at 30m) the transaction is put back to `QUEUED` and the normal outbound worker re-runs it. It stays **pinned to the vendor that may have acted** and replays the same vendor-side idempotency key, so the vendor returns its existing record rather than creating a second one. The usual event is emitted (`payment.submitted`, …) and Core never sees the detour. Each sweep gets a fresh retry budget; the circuit breaker still applies, so keep the first delay ≥ the breaker cooldown.
3. **Escalate** after `maxSweeps` (5) or once older than `maxAgeMs` (24h, the assumed vendor idempotency window: a replay after that could be a brand-new payment). It stays parked with `failure_code = RECONCILIATION_ESCALATED`, an `ops.reconciliation` `reconciliation.escalated` alert is raised, and automation stops.
4. **Operators** (`x-admin-key`): `GET /admin/reconciliation`; `POST /admin/reconciliation/:id/retry` (one more attempt now, even if escalated); `POST /admin/reconciliation/:id/write-off` `{by, reason}` declares it `FAILED` (`RECONCILIATION_WRITE_OFF`) and emits the canonical failure event. Write off only after checking the vendor's own records.

## Retries (no sleeping in handlers)

Workers never sleep or throw to get a retry. When a command (or a webhook that beat our own commit) needs another attempt, the handler writes a **delayed copy** of the message to the outbox (`next_attempt_at = now + min(retryMaxMs, retryBaseMs · 2^(n-1))`) and returns `RETRY`, so the offset is committed and the partition keeps moving. The relay publishes the copy once it is due.

- Delayed rows hold back later messages with the *same topic + key* (per-entity order is preserved) but nothing else.
- Retry state lives in the database (`provider_attempts` rounds, `webhook_audit_logs.attempts`), so a crash loses nothing. If a process dies after scheduling but before committing the offset, the original is redelivered as well; the `QUEUED` guard, pinning and round budget make the extra copy harmless.
- Defaults: outbound `retryBaseMs 200`, `retryMaxMs 5s`; webhooks use the same shape. Retries are bounded (`maxRounds` → fail / reconcile, `maxAttempts` → DLQ).
- Handler results: outbound `DONE | RETRY | IGNORED`; webhooks `APPLIED | IGNORED | DLQ | SKIPPED | RETRY`. `RetryLaterError` no longer exists.

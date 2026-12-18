# StrataSwitch

Event-driven provider abstraction & multi-rail orchestration engine. Keeps vendor schemas,
webhooks, rate limits and outages out of Fintech Core business logic.

## Status

- [x] **Milestone 1** – infrastructure, DB schema, canonical contracts
- [x] **Milestone 2** – provider adapters & chaos sandbox
- [x] **Milestone 3** – circuit breaker, rate limiter, idempotency
- [ ] Milestone 4 – outbox relay, orchestrator, router
- [ ] Milestone 5 – webhook ingestion & normalisation
- [ ] Milestone 6 – failover / hot-swap integration tests

## Quick start

```bash
cp .env.example .env
npm install
npm run infra:up        # Postgres :5432, Redis :6379, Redpanda :19092, Console :8080
npm run db:migrate      # applies ./drizzle migrations
npm run dev             # Fastify on :3000  (GET /health, GET /ready)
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

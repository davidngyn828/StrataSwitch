# StrataSwitch

Event-driven provider abstraction & multi-rail orchestration engine. Keeps vendor schemas,
webhooks, rate limits and outages out of Fintech Core business logic.

## Status

- [x] **Milestone 1** – infrastructure, DB schema, canonical contracts
- [ ] Milestone 2 – adapters & chaos sandbox
- [ ] Milestone 3 – circuit breaker, rate limiter, idempotency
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
npm test                # unit tests
npm run typecheck
npm run db:generate     # after editing src/db/schema.ts
```

## Layout

| Path | Purpose |
| --- | --- |
| `src/canonical/` | Zod canonical models: KYC, payments, event envelope, topic names |
| `src/db/schema.ts` | Drizzle tables: `transactions`, `outbox_events`, `routing_policies`, `webhook_audit_logs`, `idempotency_keys` |
| `src/config/env.ts` | Validated environment |
| `src/api/app.ts` | Fastify app factory (health/readiness for now) |

## Design notes

- Money is always integer minor units; rail/currency/destination compatibility is validated in the canonical schema (`RAIL_RULES`).
- `CanonicalEvent` is a discriminated union; `entity_id` is the Kafka partition key to preserve per-entity ordering.
- `webhook_audit_logs` has a partial unique index on `(provider_id, dedup_key)` for valid-signature deliveries only, so forged requests can't pre-empt a genuine event.
- `outbox_events` uses an identity id so the relay publishes in insert order.
- Card issuing (`CardProgram`) is specified but deferred; it is not part of Milestone 1.

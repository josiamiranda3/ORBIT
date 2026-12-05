# ORBIT — Distributed Systems Orchestrator

> A backend-only platform for coordinating microservices: API gateway, service
> discovery, declarative workflow orchestration, saga compensation and
> fault-tolerant service communication. No frontend, no dashboards beyond the
> operational ones (Grafana).

[![CI](https://github.com/your-org/orbit/actions/workflows/ci.yml/badge.svg)](.github/workflows/ci.yml)

---

## Overview

ORBIT is a working implementation of the infrastructure layer a microservice
estate usually has to build (and often builds badly): a gateway that routes and
protects traffic, a registry that tracks instances as they come and go, an
orchestrator that runs multi-service business transactions with compensating
actions, and a set of small services that behave like real ones — independent
processes, independent databases, real messaging.

Everything in this repository runs. Every claim in the documentation below is
backed either by an automated test, by an executed demonstration scenario, or by
both. `artifacts/reports/` contains the raw evidence produced by the last run.

### What it demonstrates

| Area | Implementation |
| --- | --- |
| API Gateway | Dynamic routes, path rewriting, 3 load-balancing strategies, Redis token-bucket rate limiting, JWT/API-key/service-HMAC auth, RBAC, idempotency keys, circuit breakers |
| Service Registry | Instance registration, heartbeat TTL, health probing state machine, Redis discovery cache, weighted discovery |
| Orchestration | Declarative JSON workflows, DAG validation with cycle detection, sequential and parallel steps, conditions, per-step retry policies, explicit state machine |
| Saga | Persistent saga state, reverse-order compensation, compensation retry, crash recovery, `COMPENSATION_FAILED` as a first-class state |
| Messaging | RabbitMQ topic exchanges, durable queues, DLX/DLQ, publisher confirms, manual acks, bounded retries, transactional outbox, consumer deduplication |
| Resilience | Circuit breaker (CLOSED/OPEN/HALF_OPEN), exponential backoff with jitter, timeouts, distributed locks with fencing tokens |
| Observability | Structured JSON logs with correlation ids, OpenTelemetry tracing, 12 Prometheus metric families, provisioned Grafana dashboard |
| Data | PostgreSQL with per-service databases, JSONB, check constraints, partial indexes, optimistic concurrency |
| Quality | 412 automated tests + 4 live verification suites, 85.28% line coverage, ESLint, TypeScript strict, Ruff, Mypy, GitHub Actions |

---

## Architecture

```mermaid
flowchart TB
    Client([API client]) -->|HTTPS + JWT / API key| GW[API Gateway<br/>:8080]

    GW -->|1. resolve route| RC[(Route cache)]
    GW -->|2. discover instances| REG[Service Registry<br/>:8081]
    GW -->|3. proxy| PAY[Payment Service<br/>:8091]
    GW -->|3. proxy| INV[Inventory Service<br/>:8092]

    ORC[Orchestrator<br/>:8082] -->|discover| REG
    ORC -->|step calls| PAY
    ORC -->|step calls| INV
    ORC -->|step calls| NOT[Notification Service<br/>:8093]

    PAY --> PG1[(orbit_payment)]
    INV --> PG2[(orbit_inventory)]
    NOT --> PG3[(orbit_notification)]
    REG --> PG0[(orbit)]
    GW --> PG0
    ORC --> PG0

    PAY --> MQ{{RabbitMQ}}
    INV --> MQ
    NOT --> MQ
    ORC --> MQ

    GW --> REDIS[(Redis)]
    REG --> REDIS
    ORC --> REDIS

    GW -.->|/metrics| PROM[Prometheus]
    ORC -.->|/metrics| PROM
    PAY -.->|/metrics| PROM
    PROM --> GRAF[Grafana]
```

The full diagram set (request flow, registration, discovery, event flow, saga,
compensation, circuit breaker, database, deployment) is in
[`docs/diagrams/`](docs/diagrams/).

### Saga orchestration

The order workflow is a four-step saga. Each forward step writes to its own
service's database; on failure the completed steps are compensated in reverse
order. There is no distributed transaction anywhere in the system.

```mermaid
sequenceDiagram
    participant O as Orchestrator
    participant I as Inventory
    participant P as Payment
    participant DB as orbit (control plane)

    O->>DB: execution RUNNING, saga STARTED
    O->>I: reserve(orderId, sku, qty)
    I-->>O: reservationId (CONFIRMED)
    O->>DB: step reserve-stock COMPLETED
    O->>P: charge(orderId, amount)
    P-->>O: REJECTED (declined)
    O->>DB: saga COMPENSATING, failedStep=charge-payment
    O->>I: release(reservationId)
    I-->>O: RELEASED
    O->>DB: compensation SUCCEEDED, saga COMPENSATED
```

The compensating action is a **business operation**, not a database rollback:
`orbit_inventory` records the reservation as `RELEASED` and returns the quantity to
`available_quantity`. Scenario B asserts exactly that, reading the owning
database rather than the HTTP response.

### Delivery guarantees

The platform promises **at-least-once**, never exactly-once. Side effects are
published through a transactional outbox so a database commit and its event
cannot diverge, and every consumer is idempotent so a redelivery is harmless.

```mermaid
flowchart LR
    A[Service transaction] -->|1. write domain row| DB[(its own database)]
    A -->|2. write outbox row, same transaction| OB[(outbox_events)]
    OB -->|3. claim with lease<br/>FOR UPDATE SKIP LOCKED| D1[Dispatcher A]
    OB -->|3. claim with lease| D2[Dispatcher B]
    D1 -->|4. publish + confirm| MQ{{RabbitMQ}}
    D2 -->|4. publish + confirm| MQ
    MQ -->|5. deliver| C[Consumer]
    C -->|6. dedupe on message id| LEDGER[(processed_messages)]
    C -->|7. fail past max retries| DLQ[(dead-letter queue)]
```

Verified: two dispatchers racing never claim the same row; pausing the broker
still lets workflows complete, and the outbox drains afterwards with zero events
lost; a duplicate delivery produces exactly one business row.

### Component boundaries

* **Gateway, Registry, Orchestrator** are separate Node processes. They share
  only the `@orbit/core` library (config, logging, HTTP plumbing, resilience
  primitives) — never state.
* **Payment, Inventory, Notification** are separate Python processes with
  **separate PostgreSQL databases**. No service can read another's tables; the
  only allowed coupling is HTTP contracts and events.
* The registry is the only component that decides whether an instance is
  healthy. The gateway consumes that decision; it never probes on its own.

---

## Technology stack

| Layer | Technology | Why |
| --- | --- | --- |
| Gateway / Registry / Orchestrator | Node.js 22+, TypeScript 5.9, Express 5, Zod 4, Pino | Event-loop friendly proxying; Zod gives one validation vocabulary across HTTP and workflow definitions |
| Microservices | Python 3.12+, FastAPI, Pydantic v2, SQLAlchemy 2.0 (async), asyncpg | Async I/O end to end; Pydantic v2 validation speed |
| Messaging | RabbitMQ 4 (AMQP 0-9-1), aio-pika (py) / amqplib (node) | Durable topic routing, DLX, publisher confirms |
| Data | PostgreSQL 16, Redis 7 | Relational integrity for state; Redis for rate limits, locks and the discovery cache |
| Observability | OpenTelemetry, Prometheus, Grafana | Vendor-neutral tracing, pull-based metrics |
| Testing | Vitest, Pytest, Testcontainers-optional | Fast unit runs, real-infrastructure integration runs |

Deliberate non-choices, documented in [`docs/adr/`](docs/adr/):
no ORM-based migrations, no Kafka, no service mesh, no exactly-once claims.

---

## Prerequisites

* Node.js ≥ 22 (developed on 24.22)
* Python ≥ 3.12 (developed on 3.12.14)
* Docker + Docker Compose v2
* ~4 GB free RAM for the full stack

---

## Installation

```bash
git clone <repo> && cd ORBIT

# 1. Environment
cp .env.example .env          # adjust ports/secrets if needed

# 2. Node dependencies
npm install

# 3. Python environment
python -m venv .venv
.venv/Scripts/python -m pip install -r requirements-dev.txt   # Windows
# source .venv/bin/activate && pip install -r requirements-dev.txt   # POSIX

# 4. Infrastructure (PostgreSQL, Redis, RabbitMQ, Prometheus, Grafana)
docker compose up -d

# 5. Schema migrations run automatically at service start.
```

> **Ports.** ORBIT uses a dedicated range (`55432`, `56379`, `55672`, `18080`,
> `18081`, `18082`, `18091-18093`, `19090`, `13000`) so it can coexist with
> other local stacks. All values live in `.env`.

---

## Configuration

Every variable is validated at process start; a missing secret fails fast with a
message naming the variable. See [`.env.example`](.env.example) for the full
list with defaults.

Key groups:

| Group | Variables |
| --- | --- |
| Database | `ORBIT_DATABASE_URL`, `PAYMENT_DATABASE_URL`, `INVENTORY_DATABASE_URL`, `NOTIFICATION_DATABASE_URL` |
| Cache / broker | `REDIS_URL`, `RABBITMQ_URL` |
| Security | `JWT_SECRET`, `SERVICE_AUTH_SECRET`, `ACCESS_TOKEN_TTL_SECONDS`, `SERVICE_AUTH_MAX_SKEW_SECONDS` |
| Gateway | `GATEWAY_PORT`, `RATE_LIMIT_*`, `GATEWAY_BREAKER_*` |
| Orchestrator | `ORCHESTRATOR_PORT`, `ORCHESTRATOR_RECOVERY_*`, `ORCHESTRATOR_MAX_CONCURRENCY` |
| Observability | `OTEL_ENABLED`, `OTEL_EXPORTER_OTLP_ENDPOINT` |

**Secrets management.** Nothing sensitive is committed. `.env` is git-ignored;
`.env.example` contains development placeholders only. For a real deployment,
inject `JWT_SECRET` and `SERVICE_AUTH_SECRET` from your secret store and rotate
them (both support rotation without downtime: JWTs expire naturally, and
service-auth accepts a single active secret — see
[`docs/SECURITY.md`](docs/SECURITY.md) for the rotation procedure and its
limitations).

---

## Running

### Option A — containers (everything)

```bash
docker compose -f docker-compose.yml -f docker-compose.services.yml up --build
```

### Option B — infrastructure in Docker, services on the host (fast iteration)

```bash
docker compose up -d postgres redis rabbitmq prometheus grafana
npm run demo:seed          # admin user, API key, routes, services, workflow
npx tsx scripts/start-local.ts   # starts all six services with logs in artifacts/logs
```

### Option C — one service at a time

```bash
npm run dev:gateway
npm run dev:registry
npm run dev:orchestrator
cd services/payment-service && ../../.venv/Scripts/python -m uvicorn app.main:app --port 18091
```

### Health

```bash
curl localhost:18080/health   # liveness  (never depends on downstreams)
curl localhost:18080/ready    # readiness (aggregates dependencies)
curl localhost:18080/metrics  # Prometheus exposition
```

---

## API

Interactive OpenAPI docs are served by each service (`/docs`, `/openapi.json`).
All application endpoints are versioned under `/api/v1` and return a uniform
envelope:

```jsonc
// success
{ "data": ..., "meta": { "requestId": "...", "correlationId": "...", "timestamp": "...", "pagination": {...} } }
// error
{ "error": { "code": "VALIDATION_ERROR", "message": "...", "details": [...] }, "meta": { ... } }
```

| Group | Endpoints |
| --- | --- |
| System | `GET /health`, `GET /ready`, `GET /metrics` |
| Auth | `POST /api/v1/auth/login`, `POST /api/v1/auth/refresh`, `POST /api/v1/auth/logout` |
| Gateway | `GET|POST /api/v1/gateway/routes`, `GET|PATCH|DELETE /api/v1/gateway/routes/{id}`, `GET /api/v1/gateway/health` |
| Registry | `POST /api/v1/registry/services`, `GET /api/v1/registry/services`, `GET|DELETE /api/v1/registry/services/{name}`, `POST /api/v1/registry/services/{name}/heartbeat`, `PATCH /api/v1/registry/services/{name}/instances/{id}` |
| Discovery | `GET /api/v1/discovery/{service_name}` |
| Workflows | `POST|GET /api/v1/workflows`, `GET /api/v1/workflows/{name}`, `POST /api/v1/workflows/{name}/execute`, `POST /api/v1/workflows/{name}/cancel`, `GET /api/v1/workflows/{name}/executions` |
| Executions | `GET /api/v1/executions`, `GET /api/v1/executions/{id}` |
| Sagas | `GET /api/v1/sagas`, `GET /api/v1/sagas/{id}`, `POST /api/v1/sagas/{id}/retry-compensation` |
| Monitoring | `GET /api/v1/monitoring/*` (gateway), `GET /api/v1/operations/stats`, `POST /api/v1/operations/recovery/run` |

Full reference: [`docs/API_GATEWAY.md`](docs/API_GATEWAY.md),
[`docs/SERVICE_REGISTRY.md`](docs/SERVICE_REGISTRY.md),
[`docs/ORCHESTRATION_ENGINE.md`](docs/ORCHESTRATION_ENGINE.md).

---

## Demonstration scenarios

Five reproducible scenarios live in `scripts/demo-scenarios.ts`. Two further
scripts control process lifecycle to prove the failure paths: the circuit breaker
lifecycle (`scripts/demo-resilience.ts`) and orchestrator crash handover
(`scripts/demo-recovery.ts`). All three write evidence to `artifacts/reports/`.

```bash
npm run demo:seed
npx tsx scripts/demo-scenarios.ts      # A–E
npx tsx scripts/demo-resilience.ts     # breaker lifecycle
npx tsx scripts/demo-recovery.ts       # orchestrator crash handover
```

### Scenario A — healthy execution (verified)

`POST /api/v1/workflows/order-fulfillment/execute` runs four steps:
reserve stock → charge payment → confirm reservation → notify. All four
succeeded; the reservation is `CONFIRMED`, the payment `CONFIRMED`, the
notification `SENT`, and the execution history shows four persisted steps.

### Scenario B — payment failure and compensation (verified)

The same workflow with `simulatePaymentFailure: true`. The payment service
answers `201` with `status: REJECTED`; the step's `expect` contract turns that
into a business failure, the saga enters `COMPENSATING`, releases the stock
reservation (reverse order), and ends `COMPENSATED`. The compensation is
recorded in `compensation_records`; the reservation is `RELEASED`; the two
later steps are `SKIPPED`.

### Scenario C — circuit breaker (verified)

`scripts/demo-resilience.ts` stops the payment service, drives traffic until the
breaker opens, confirms calls fail fast with `503 CIRCUIT_OPEN` in ~5 ms without
touching the network, waits out the recovery timeout, restarts the service, and
observes `HALF_OPEN` → `CLOSED` after the success threshold. All six assertions
pass.

### Scenario D — distributed discovery (verified)

Instances register themselves and heartbeat; the registry expires a silent
instance, excludes it from discovery, and restores it on re-registration.
Weighted and round-robin strategies are both exercised.

### Scenario E — message reliability (verified)

A duplicated notification request is deduplicated by `(order_id, template,
channel)`; the ledger holds exactly one row. The integration suite additionally
proves at-least-once delivery, retry-then-DLQ, durable late-consumer recovery
and unparseable-message dead-lettering.

### Scenario F — orchestrator crash handover (verified)

`scripts/demo-recovery.ts` starts a **second orchestrator process** pointed at
the same database, creates an execution abandoned by a dead instance (a `RUNNING`
row with a ten-minute-old heartbeat), and watches the survivor's recovery loop
resume it. The execution reached `COMPLETED` with all four steps terminal, and
the recovered execution was removed afterwards. This is the failure mode that
cannot be proven by unit tests alone.

---

## Testing

```bash
npm test                                   # unit tests (no infrastructure)
npx vitest run --config vitest.integration.config.ts   # real PG/Redis/RabbitMQ
npx vitest run --config vitest.coverage.config.ts --coverage  # full suite + thresholds
pytest tests/python -q                     # Python unit tests
ruff check services tests && mypy services # Python lint / types
npx eslint . && npx tsc -p tsconfig.json --noEmit      # Node lint / types
```

Latest run:

| Suite | Tests | Result |
| --- | --- | --- |
| Vitest unit | 322 | pass |
| Vitest integration | 38 | pass |
| Pytest | 52 | pass |
| Coverage (unit + integration) | - | **85.28% lines** |

Details, including how resilience and security are tested:
[`docs/TESTING.md`](docs/TESTING.md).

---

## Engineering decisions

Recorded as ADRs — each states the context, the decision and its consequences,
including the tradeoffs accepted:

| ADR | Decision |
| --- | --- |
| [001](docs/adr/001-monorepo-multi-process.md) | Monorepo with independent processes, not a single deployable |
| [002](docs/adr/002-transactional-outbox.md) | Transactional outbox instead of publishing inside the request |
| [003](docs/adr/003-saga-over-2pc.md) | Business compensation instead of distributed transactions |
| [004](docs/adr/004-explicit-state-machines.md) | Explicit transition tables instead of status string guards |
| [005](docs/adr/005-plain-sql-migrations.md) | Plain SQL migrations with checksums, not an ORM migration chain |
| [006](docs/adr/006-circuit-breaker-scope.md) | Breaker per target service, shared by gateway and orchestrator |
| [007](docs/adr/007-database-per-service.md) | One database per microservice, no shared tables |
| [008](docs/adr/008-at-least-once.md) | At-least-once delivery with idempotent consumers, never exactly-once |

---

## Known limitations

These are real and intentional; see
[`docs/IMPLEMENTATION_STATUS.md`](docs/IMPLEMENTATION_STATUS.md) for the full
list with rationale.

1. **Single-node Redis.** Locks and rate limits depend on one Redis instance.
   Redis Cluster would change the Lua scripts (keys must hash to one slot).
2. **Service-auth replay cache is per process.** Horizontal scale-out of a
   service needs a shared nonce store; documented in `docs/SECURITY.md`.
3. **The workflow engine executes in-process.** A crashed orchestrator leaves
   work for the recovery loop (bounded by `ORCHESTRATOR_RECOVERY_STALE_SECONDS`);
   recovery is at-least-once, so steps must be idempotent — which is why every
   service call carries a deterministic idempotency key.
4. **No distributed tracing through RabbitMQ beyond a copied `traceparent`** —
   AMQP has no native context propagation; the broker's spans are linked but the
   message hop is not a parent-child relationship.
5. **Benchmarks are single-host.** Throughput numbers describe a laptop, not a
   production cluster. See [`docs/PERFORMANCE.md`](docs/PERFORMANCE.md).
6. **The UI is Grafana only.** There is no bespoke frontend, by requirement.

---

## Repository layout

```
packages/
  core/                 # shared Node runtime: config, logging, HTTP, auth, resilience, messaging
  api-gateway/          # gateway + control plane + data plane
  service-registry/     # registry, discovery, health prober
  orchestrator/         # workflow engine, saga, recovery, outbox
services/
  shared/orbit_shared/  # shared Python runtime (config, db, security, messaging, outbox, registry client)
  payment-service/      # own app, own database, own migrations
  inventory-service/
  notification-service/
infra/                  # prometheus, grafana provisioning
docs/                   # architecture, per-component docs, ADRs, diagrams, audit
scripts/                # seed, local supervisor, demo scenarios, resilience demo, load test
tests/                  # integration, python, e2e, load
```

---

## Portfolio description

* [English](docs/PORTFOLIO.md)
* [Portugues (BR)](docs/PORTFOLIO.pt-BR.md)

Both are short, factual summaries of what was built, what was verified, and what
remains limited. The full engineering audit with evidence is in
[docs/FINAL_ENGINEERING_AUDIT.md](docs/FINAL_ENGINEERING_AUDIT.md).

## License

MIT.

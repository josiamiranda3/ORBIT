# ORBIT — Portfolio Description

> A backend-only distributed systems platform built to demonstrate, with running
> code and recorded evidence, how independent services coordinate a multi-step
> business transaction without a shared database and without a distributed
> transaction.

---

## Project name

**ORBIT — Distributed Systems Orchestrator**

## Technical category

Backend engineering · distributed systems · microservices · event-driven
architecture · workflow orchestration.

Not a CRUD application with microservice packaging. The problems it addresses are
the ones that only appear once services are genuinely independent: partial
failure, compensation, message redelivery, duplicate delivery, and honest
observability when a dependency is degraded.

## Architecture

Six **independent processes**, each with its own database and its own failure
domain:

| Process | Runtime | Port | Owns |
| --- | --- | --- | --- |
| API Gateway | Node.js / TypeScript | 18080 | Routing, auth, rate limits, idempotency, circuit breaking |
| Service Registry | Node.js / TypeScript | 18081 | Registration, TTL, health state machine, discovery |
| Orchestrator | Node.js / TypeScript | 18082 | Workflow DAG, saga coordination, outbox, recovery |
| Payment Service | Python / FastAPI | 18091 | `orbit_payment` |
| Inventory Service | Python / FastAPI | 18092 | `orbit_inventory` |
| Notification Service | Python / FastAPI | 18093 | `orbit_notification` |

Two runtimes are a deliberate choice, not an accident of history: it proves the
service contracts are transport-level (HTTP + AMQP + HMAC), not language-level.

Communication is mixed by design:
- **synchronous** HTTP for request/response steps, with timeouts and circuit
  breakers;
- **asynchronous** AMQP events for side effects, published through a
  transactional outbox.

## Key engineering challenges addressed

1. **Distributed transaction without 2PC.** A four-step order workflow (reserve
   stock → charge payment → confirm reservation → notify) compensates in reverse
   order when a step fails. Verified by reading the *owning service's database*,
   not the HTTP response: the reservation is `RELEASED`, the stock quantity is
   physically returned, the payment is `REJECTED`, and the saga row says
   `COMPENSATED` with the failed step recorded.

2. **Dual-write problem.** Writing to the database and publishing to the broker
   cannot be atomic. A transactional outbox with a `DISPATCHING` lease and
   `FOR UPDATE SKIP LOCKED` claiming guarantees that an event is published at
   least once, and that two dispatchers never claim the same row. Verified by
   racing two dispatchers and by pausing the broker: workflows still complete,
   and the outbox drains with zero lost events afterwards.

3. **Exactly-once is a lie.** The platform promises at-least-once delivery and
   makes consumers idempotent rather than pretending otherwise. Duplicate
   delivery is a tested scenario, not an afterthought.

4. **Honest degradation.** Pausing Redis (accepting TCP, never replying) used to
   hang the gateway indefinitely — the audit found this. Every Redis round-trip
   on a request path is now bounded by a deadline, so a hung dependency degrades
   to the local fallback and the response says `x-ratelimit-mode: local-fallback`.

5. **Recovery after a crash.** A second orchestrator process detects an execution
   abandoned by a dead instance (stale heartbeat) and resumes it to completion.
   Demonstrated against two real processes, not injected rows.

6. **Observability that can be trusted.** Metrics with bounded label cardinality,
   W3C trace propagation across three services in one trace, and a Grafana
   dashboard whose every panel query was executed against live Prometheus.

## Technologies

Node.js 24 · TypeScript 5 (strict) · Express 5 · Zod · PostgreSQL 16 · Redis 7 ·
RabbitMQ 4 · Python 3.12 · FastAPI · SQLAlchemy async · Pydantic · OpenTelemetry ·
Prometheus · Grafana · Docker Compose · GitHub Actions · Vitest · Pytest · Ruff ·
Mypy · ESLint.

The list matters less than the selection criteria: plain SQL migrations instead of
an ORM for the Node services, explicit state machines instead of scattered
booleans, and hand-written resilience primitives (circuit breaker, token bucket,
fencing-token lock) rather than libraries, so the behaviour is inspectable.

## Verified results

Every number below came from a command run against the live stack during the
audit. Where something was not executed, this document says so.

| Property | Result |
| --- | --- |
| Automated tests | **412** (322 Vitest unit, 38 Vitest integration, 52 Pytest) |
| Line coverage | **85.28 %** |
| Static analysis | ESLint, `tsc --strict`, Ruff (lint + format), Mypy — all clean |
| Functional audit | **59/59** independent checks |
| Failure/recovery audit | **33/33** checks across six real fault scenarios |
| Demo scenarios | **5/5** (A–E) plus crash handover (6/6) |
| Circuit breaker | **6/6** assertions, CLOSED → OPEN → fast-fail → HALF_OPEN → CLOSED |
| Distributed tracing | **4/4** checks; 6/6 services export; one trace spans 3 services, 21 spans, depth 5 |
| Docker images | Both build, start against live PostgreSQL, serve traffic, shut down gracefully in ~1.1 s |
| Prometheus | 7/7 scrape targets up |

## Known limitations

Stated plainly, because a portfolio project that hides its edges is not
believable:

- **CI has never run on GitHub.** The workflow is validated locally and every
  referenced script exists, but there is no remote. Classified as *blocked by
  external dependency*, not as passing.
- **Benchmarks are from a shared, memory-starved laptop** (5.8 GiB, 11 containers
  from other projects). Throughput figures describe that host. The one
  transferable result is the *ratio*: tracing costs ~2.2× throughput.
- **No 1 000-concurrency benchmark.** The host cannot sustain it.
- Redis is single-node; the service-auth nonce cache is per process; JWT is HS256
  with a shared secret; there is no mTLS and no Kubernetes manifests.
- Workflow execution is in-process, so recovery waits for the sweep interval
  (60 s by default) rather than resuming instantly.

## Repository instructions

```bash
git clone <repo> && cd ORBIT
cp .env.example .env
npm ci
python -m venv .venv && .venv/Scripts/pip install -r requirements-dev.txt   # Windows
docker compose up -d postgres redis rabbitmq prometheus grafana
npx tsx scripts/start-local.ts          # starts all six services
npx tsx scripts/seed-demo.ts            # admin user, routes, workflow definition
npx tsx scripts/demo-scenarios.ts       # scenarios A–E, writes evidence
npx tsx tests/audit/functional-audit.ts # 59 independent checks
```

Full documentation: [`README.md`](../README.md), [`docs/`](.),
[`docs/FINAL_ENGINEERING_AUDIT.md`](FINAL_ENGINEERING_AUDIT.md).

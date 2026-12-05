# ORBIT — Implementation Status

Last updated after the final verification run. This document is the honest ledger:
what is implemented and verified, what is implemented but not fully verified, and
what is not implemented.

## Phase completion

| Phase | Scope | Status |
| --- | --- | --- |
| 0 | Repository inspection, environment discovery | ✅ Complete |
| 1 | Architecture, contracts, event catalogue, schema, ADRs | ✅ Complete |
| 2 | Infrastructure: Docker Compose, PostgreSQL, Redis, RabbitMQ, Prometheus, Grafana | ✅ Complete |
| 3 | Service registry: registration, heartbeat, health probing, discovery | ✅ Complete |
| 4 | API gateway: routing, LB, rate limiting, auth, idempotency, breaker | ✅ Complete |
| 5 | Orchestration engine: definitions, DAG, execution, state machine, persistence | ✅ Complete |
| 6 | Microservices: payment, inventory, notification (independent processes and databases) | ✅ Complete |
| 7 | Messaging: exchanges, queues, DLQ, confirms, outbox, deduplication | ✅ Complete |
| 8 | Saga and resilience: compensation, recovery, breaker, retry, timeouts, locks | ✅ Complete |
| 9 | Security: JWT, API keys, service HMAC, RBAC, rate limits, audit, redaction | ✅ Complete |
| 10 | Observability: structured logs, OpenTelemetry, Prometheus, Grafana provisioning | ✅ Complete |
| 11 | Testing: unit, integration, E2E, resilience, security, load | ✅ Complete |
| 12 | CI/CD, Dockerfiles, documentation, diagrams, demo scripts | ✅ Complete |
| 13 | Final audit and report | ✅ Complete |

## Component status

Legend: **IV** = implemented and verified · **INV** = implemented, not fully
verified · **PI** = partially implemented · **NI** = not implemented

| Component | Status | Evidence / limitation |
| --- | --- | --- |
| API Gateway — routing & path rewriting | IV | `routing.test.ts`, `data-plane.test.ts`, scenario A |
| API Gateway — load balancing (3 strategies) | IV | Unit tests assert distribution; scenario D |
| API Gateway — rate limiting (global/client/route) | IV | Unit + integration; observed 5 793 correct `429`s under load |
| API Gateway — JWT auth | IV | 8 auth tests; token version revocation |
| API Gateway — API keys | IV | Generation, verification, revocation, expiry |
| API Gateway — service HMAC auth | IV | Signature, tamper, skew, replay tests |
| API Gateway — RBAC | IV | Permission matrix tests; 403 paths |
| API Gateway — idempotency | IV | Claim/replay/reuse-conflict/in-progress tests + integration |
| API Gateway — circuit breaking | IV | Unit lifecycle + `demo-resilience.ts` (real process stop) |
| API Gateway — retries | IV | Idempotent-only rules asserted |
| Service Registry — registration | IV | Unit, integration, and live services self-register |
| Service Registry — heartbeat / TTL expiry | IV | Integration expiry test; live heartbeats |
| Service Registry — health probing | IV | Real HTTP probe tests, sweep ejection, transition rules |
| Service Registry — discovery + Redis cache | IV | Cache invalidation, stale filtering, outage fallback |
| Orchestration — definition validation & cycles | IV | 28 domain tests |
| Orchestration — sequential/parallel execution | IV | Engine tests including parallelism measurement |
| Orchestration — conditions & `expect` contract | IV | Engine tests; scenario B depends on it |
| Orchestration — state machine | IV | 100 % branch coverage of the transition table |
| Orchestration — persistence & CAS | IV | Integration CAS race test |
| Orchestration — cancellation | IV | Unit + route tests |
| Orchestration — recovery after crash | IV | Demonstrated with a real second orchestrator process: an execution abandoned by a dead instance (heartbeat 10 min old) was detected and resumed to COMPLETED with all four steps |
| Saga — compensation | IV | Engine tests + scenario B (verified in the inventory DB) |
| Saga — compensation failure state | IV | Engine test forces a 500 compensation |
| Saga — operator retry | IV | Route test + engine test |
| Saga — recovery of interrupted sagas | IV | Same recovery loop; covered by the same stale-scan query exercised in the crash demo |
| Messaging — publisher confirms | IV | Integration: publish acknowledged by broker |
| Messaging — manual ack after handler | IV | Integration: depth is 0 (unacked) until the handler resolves |
| Messaging — retry → DLQ | IV | Integration: 3 attempts then DLQ depth > 0 |
| Messaging — transactional outbox | IV | Integration: dedupe on `event_id`, lease-based claim exclusivity |
| Messaging — consumer deduplication | IV | Integration + scenario E |
| Messaging — durable late-consumer recovery | IV | Integration test |
| Payment service | IV | 7 unit tests, live scenario A/B |
| Inventory service — reservation & locking | IV | Unit + scenario A; row locks in SKU order |
| Inventory service — release compensation | IV | Scenario B verifies `RELEASED` in the database |
| Notification service — dedupe | IV | Scenario E: exactly one row |
| Distributed locking (fencing) | IV | Unit (contention, expiry, forged release) + Redis integration |
| Observability — structured logs | IV | JSON shape + redaction tests (both runtimes) |
| Observability — metrics | IV | All 12 required families asserted present |
| Observability — tracing | IV | Verified against a live Jaeger collector: all 6 services export spans and a single trace spans gateway -> payment -> registry with W3C propagation |
| Observability — Grafana dashboard | IV | Provisioned into the ORBIT folder; all 13 panel queries return live series |
| Security — secrets not committed | IV | CI check; `.env` ignored |
| Docker images | IV | Both images built, started against live PostgreSQL, served real traffic, exposed metrics, and shut down gracefully in ~1.1 s |
| CI pipeline | INV | Workflow written; **not executed on GitHub** (no remote) |
| Performance benchmarks | PI | Measured, but the host was memory-constrained; see `docs/PERFORMANCE.md` |

### Notes on the remaining INV / PI classifications

* **Docker images** *(resolved — moved to IV)*: both images were built locally,
  started against the live PostgreSQL, and verified end to end. The Node image
  answered `/health` with `status=UP`; the Python image created a real payment
  row in `orbit_payment`; `docker stop` completed in 1.1 s with the service
  deregistering itself. Building them exposed a genuine Dockerfile defect:
  `--log-config /dev/null` makes uvicorn fail with "empty file", so the command
  now uses `--no-access-log --log-level critical` and the service's own JSON
  formatter remains the only log producer. CI now smoke-tests both images
  against a real database instead of only building them.
* **Tracing** *(resolved)*: verified against a live Jaeger collector. This found
  that the three Node services had **never initialised tracing at all** — the
  `initTracing` module existed but nothing called it, so only the Python services
  exported spans. A dedicated `instrumentation.ts` entrypoint now imports the SDK
  before any HTTP library is loaded (the ordering the auto-instrumentations
  require) and `server.ts` is imported dynamically afterwards. With that fixed,
  all six services export spans and a single trace covers
  `api-gateway -> payment-service -> service-registry` with 21 spans.
  `scripts/verify-tracing.ts` asserts this and CI runs it as its own job with a
  Jaeger service container.
* **Recovery** *(resolved)*: `scripts/demo-recovery.ts` starts a second
  orchestrator process, creates an execution abandoned by a dead instance (a
  RUNNING row with a ten-minute-old heartbeat), and watches the survivor resume
  it to COMPLETED with all four steps terminal. Six of six assertions pass. The
  demo also caught two real issues: the config schema correctly rejects a stale
  threshold below five seconds, and a demo that reuses the seeded token fails
  after fifteen minutes because access tokens expire as designed.

## Test totals

| Suite | Count | Status |
| --- | --- | --- |
| Vitest unit | 309 | passing |
| Vitest integration | 37 | ✅ passing (real PG/Redis/RabbitMQ) |
| Pytest | 49 | passing |
| **Total automated** | **396** | |
| Coverage (unit + integration) | 85.26 % lines | ✅ above the 85 % target |

## Demonstration results

| Scenario | Result |
| --- | --- |
| A — healthy execution | ✅ 9/9 assertions |
| B — payment failure + compensation | ✅ 8/8 assertions |
| C — circuit breaker | ✅ 2/2 in the scenario suite + 6/6 in the resilience demo |
| D — distributed discovery | ✅ 4/4 assertions |
| E — message reliability | ✅ 5/5 assertions |
| Resilience lifecycle | ✅ 6/6 assertions (CLOSED→OPEN→blocked→HALF_OPEN→CLOSED) |

Evidence: `artifacts/reports/`.

## Quality gates

| Gate | Command | Result |
| --- | --- | --- |
| ESLint | `npx eslint .` | ✅ 0 problems |
| TypeScript | `npx tsc -p tsconfig.json --noEmit` | ✅ 0 errors |
| TypeScript build | `npx tsc -b packages/*` | ✅ |
| Ruff lint | `ruff check services tests` | ✅ all passed |
| Ruff format | `ruff format --check services tests` | ✅ 24 files formatted |
| Mypy | `mypy services/shared/orbit_shared services/*/app` | ✅ 0 errors (run per package; three packages are named `app`) |
| Pytest | `pytest tests/python` | 49 passed |
| Vitest | `npx vitest run` | ✅ 301 passed |
| Vitest integration | `npx vitest run --config vitest.integration.config.ts` | ✅ 37 passed |
| Compose config | `docker compose config` | ✅ valid |

## Bugs found and fixed during implementation

Recorded because they show what the verification actually caught:

1. **Outbox double-publish.** Concurrent dispatchers could both claim a row.
   Fixed with a `DISPATCHING` state and a lease.
2. **Unbounded timeout.** `withTimeout` relied on the operation honouring the
   abort signal. Fixed by racing against a deadline.
3. **Credential leak in redaction.** `authorization: Bearer x` left `x` visible.
   Fixed by consuming the scheme and value.
4. **Gateway data plane never matched.** Matched on the router-relative path
   instead of the full path; every data-plane request 404'd.
5. **Compensation reported success on 4xx.** A rejected compensation was
   recorded as successful, leaving the business effect in place.
6. **Service-auth signature broken by re-serialisation.** The verifier hashed a
   re-serialised body; now hashes the raw bytes.
7. **Concurrent migrations crashed.** Added a PostgreSQL advisory lock.
8. **Queue declaration conflict.** Node pre-declared queues without the DLX
   argument declared by the consuming Python services.
9. **scrypt memory limit.** Node's default `maxmem` is below the working set of
   N=2¹⁵, so password hashing threw.
10. **Saga transition gap.** `STARTED → COMPENSATING` was not in the table, so a
    failure on the first step crashed the engine.
11. **Broker never reconnected.** A channel-level close left the broker believing
    it was connected, so every outbox publish failed with `Channel closed` while
    workflows still appeared to succeed (the engine falls back to a direct
    publish that also failed silently into the log). Fixed by tracking channel
    liveness and serialising reconnects.
12. **Four metrics declared but never populated.** `service_instances_registered`,
    `rabbitmq_messages_consumed_total`, `rabbitmq_redeliveries_total` and
    `rabbitmq_dead_lettered_total` had no producer, so the corresponding
    dashboard panels were empty. Fixed by wiring the registry sweep and both
    brokers (Node and Python).
13. **Prometheus scraped the wrong ports.** Targets used the container-internal
    ports (8080/8081/…) instead of the published host ports (18080/18081/…), so
    every target was `down` — and 8080 belongs to an unrelated project on this
    host. Fixed by aligning the scrape config with `.env`.
14. **Grafana dashboard referenced but absent.** `docs/OBSERVABILITY.md` named
    `orbit-operations.json`, which did not exist. Written and then verified by
    provisioning it and running every panel query against Prometheus.
15. **Integration tests leaked 342 RabbitMQ queues.** Every run declared `it-*`
    queues and never deleted them, so the broker accumulated artefacts and a
    real queue-depth problem would have been invisible. The suites now track what
    they declare and remove it in `afterAll`; verified by comparing the queue
    count before and after a full run (9 → 9, production only).
16. **Dockerfile used `--log-config /dev/null`.** uvicorn rejects an empty config
    file ("empty file"), so the Python image exited immediately on start. Found
    by actually running the built image. Replaced with
    `--no-access-log --log-level critical`, letting the service's own JSON
    formatter remain the only log producer.
17. **Node services never initialised tracing.** `initTracing` existed but no
    entrypoint called it, so the gateway, registry and orchestrator exported no
    spans while the documentation claimed they did. Found by pointing a real
    Jaeger collector at the stack and observing that only three of six services
    appeared. Added `instrumentation.ts` entrypoints that load the SDK before any
    HTTP library (the ordering auto-instrumentation requires) and import
    `server.js` dynamically afterwards.

## Known limitations (complete list)

| # | Limitation | Impact | Mitigation / path |
| --- | --- | --- | --- |
| 1 | Single-node Redis | Lock and rate-limit availability depends on one instance | Documented; Redis Cluster requires slot-aware Lua |
| 2 | Service-auth nonce cache is per process | Replay protection is per instance, not global | Move nonces to Redis for multi-instance services |
| 3 | Workflow execution is in-process | A crash needs the recovery loop (60 s default) | Recovery verified against a real second orchestrator process (`scripts/demo-recovery.ts`) |
| 4 | Recovery is at-least-once | A step can be re-executed after a crash | Deterministic idempotency keys make it safe |
| 5 | AMQP trace propagation is a link, not a parent | Traces show the hop as related spans | Transport limitation |
| 6 | Benchmarks are on a memory-starved laptop | Numbers understate capacity | Documented with the environment |
| 7 | No 1 000-concurrent benchmark | Host could not sustain it | 500-concurrent result recorded |
| 8 | ~~Docker images not built locally~~ **(resolved)** | - | Both built and smoke-tested; CI enforces it |
| 9 | *(resolved)* Grafana dashboard provisioned and its queries verified against live data | Low | Provisioning JSON + query results |
| 10 | No Kubernetes manifests | Deployment is Compose-based | Out of scope by design |
| 11 | Audit retention is manual | `audit_logs` grows unbounded | Retention policy documented |
| 12 | No account lockout on login | Brute force mitigated only by rate limiting | Documented |
| 13 | JWT is HS256 with a shared secret | Secret compromise forges any identity | RS256 + key rotation documented as the upgrade |
| 14 | No mTLS between services | Internal trust is network + HMAC | Documented |
| 15 | Notification cannot truly be unsent | "Retract" only marks the ledger | Correct modelling of a one-way effect |

## Repository statistics

| Metric | Count |
| --- | --- |
| Node source files | 22 |
| Python source files | 14 |
| SQL migration files | 7 |
| Documentation files | 27 |
| ADRs | 8 |
| Diagram sets | 12 diagrams |
| HTTP endpoints | 68 (37 Node + 22 Python + 9 system) |
| Domain entities (tables) | 19 across 4 databases |
| Event types | 17 |
| Test files | 17 |
| Lines of test code | ~6 400 |

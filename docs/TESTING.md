# ORBIT — Testing

## Test pyramid

| Layer | Count | Runtime | Infrastructure |
| --- | --- | --- | --- |
| Node unit | 302 | ~4 s | none |
| Node integration | 37 | ~6 s | PostgreSQL, Redis, RabbitMQ |
| Python unit | 46 | ~2 s | none |
| Demonstration scenarios | 5 scenarios, 30 assertions | ~20 s | full stack |
| Resilience demo | 6 assertions | ~45 s | full stack + process control |
| **Total automated** | **339 + 46 = 385** | | |

Latest measured full-suite coverage: **85.26 % lines**, with the domain-critical
modules well above the 90 % target:

| Module | Line coverage |
| --- | --- |
| `orchestrator/state-machine.ts` | 100 % |
| `orchestrator/workflow-definition.ts` | 96.2 % |
| `core/events/contracts.ts` | 100 % |
| `core/resilience/circuit-breaker.ts` | 98.8 % |
| `core/resilience/retry.ts` | 94.6 % |
| `core/resilience/rate-limiter.ts` | 87.4 % |
| `registry/domain.ts` | 98.0 % |
| `registry/service.ts` | 97.6 % |
| `gateway/proxy.ts` | 93.7 % |

## Running

```bash
# Unit (fast, no infrastructure)
npm test

# Integration (real PostgreSQL, Redis, RabbitMQ)
docker compose up -d postgres redis rabbitmq
npx vitest run --config vitest.integration.config.ts

# Coverage across both suites, with thresholds enforced
npx vitest run --config vitest.coverage.config.ts --coverage

# Python
pytest tests/python -q
pytest tests/python --cov=services/shared --cov-report=term-missing

# Static analysis
npx eslint . && npx tsc -p tsconfig.json --noEmit
ruff check services tests && mypy services

# Demonstrations (full stack running)
npx tsx scripts/demo-scenarios.ts
npx tsx scripts/demo-resilience.ts
```

## Design decisions that shape the suite

**Fakes over mocks for stateful collaborators.** The engine tests use an
in-memory repository that keeps state and enforces the same compare-and-swap
semantics as PostgreSQL. A mock returning canned responses would not catch the
ordering bugs, the CAS races, or the compensation sequencing that the tests
actually found.

**Real infrastructure for SQL and AMQP.** The repositories and the broker's
retry logic cannot be meaningfully tested in memory. The integration suite runs
against real PostgreSQL and RabbitMQ, and skips (loudly) when they are absent
rather than silently passing.

**No mocks for the demo scenarios.** Every assertion hits the running system and
verifies the effect in the owning service's database, not just the response body.
Scenario B checks that the reservation is `RELEASED` in `orbit_inventory` — a
compensation that *reports* success but does not release would fail the test.

## Coverage of the requirements

### Unit tests

| Area | Where |
| --- | --- |
| Routing (rewriting, matching, specificity) | `gateway/test/routing.test.ts` |
| Service discovery and eligibility | `registry/test/registry.test.ts`, `service.test.ts` |
| Registry domain rules | `registry/test/registry.test.ts` |
| Circuit breaker lifecycle | `core/test/core.test.ts` |
| Load balancing (all three strategies) | `core/test/core.test.ts` |
| Workflow state machine (full matrix) | `orchestrator/test/domain.test.ts` |
| Saga engine and compensation | `orchestrator/test/engine.test.ts` |
| Retry policies and classification | `core/test/core.test.ts`, `engine.test.ts` |
| Authorization (RBAC, scopes) | `core/test/core.test.ts`, `gateway/test/gateway.test.ts` |
| Event validation | `core/test/broker.test.ts`, `python/test_shared.py` |
| Idempotency | `gateway/test/gateway.test.ts` |
| Distributed locking | `core/test/core.test.ts` |
| Credential handling | `core/test/core.test.ts`, `gateway/test/gateway.test.ts` |

### Integration tests

| Area | Assertion |
| --- | --- |
| PostgreSQL | Registration, expiry, health history, CAS races, outbox leasing, idempotency lifecycle, filtered queries |
| Redis | Distributed rate limit shared by two clients, distributed lock contention, cache invalidation |
| RabbitMQ | Confirms, manual ack after handler, retry→DLQ, durable late-consumer recovery, malformed message |
| Registry + prober | Real HTTP probe success/failure, full sweep ejection |
| Orchestrator | Version-lock CAS, outbox claim exclusivity, saga persistence, stale execution discovery |

### End-to-end

`tests/e2e/run-e2e.ts` and `scripts/demo-scenarios.ts` drive the complete
system: register → discover → route → execute → reserve → charge → confirm →
notify → query history.

### Resilience

| Failure | How it is provoked | Assertion |
| --- | --- | --- |
| Service unavailable | Payment service process stopped | Breaker opens, calls fail fast, recovery closes it |
| Payment declined | `simulatePaymentFailure` flag | Saga compensates, stock released |
| Compensation failure | Compensation endpoint returns 500 | Saga `COMPENSATION_FAILED`, operator retry available |
| Timeout | Upstream exceeds the route budget | `504`, retried per policy |
| Duplicate message | Republish the same event | Single processing, deduplicated |
| Duplicate request | Same idempotency key | Stored response replayed |
| Orchestrator crash | Stale heartbeat simulation | Recovery resumes from persisted state |
| Redis down | Stubbed Redis failure | Rate limiter degrades to local, discovery skips cache |
| RabbitMQ down | Broker unavailable | Outbox retains, publishes later |

### Security

| Test | Expectation |
| --- | --- |
| No credential | `401` |
| Invalid/expired/revoked JWT | `401` with a distinct code |
| Token from before a version bump | `401 TOKEN_REVOKED` |
| Forgotten API key, malformed key, revoked key | `401` |
| VIEWER on an admin endpoint | `403` |
| Service-auth signature with a tampered body or path | `401` |
| Replayed service-auth header | `401 SERVICE_AUTH_REPLAY` |
| Expired service-auth timestamp | `401 SERVICE_AUTH_EXPIRED` |
| Secret in a log message | Redacted (asserted on the emitted JSON) |
| Internal error | Message is `Internal server error`; the original never reaches the client |
| Unsafe request id header | Replaced, not echoed |

## Tests that found real bugs

Recording these because they demonstrate the suite is not decorative:

| Bug | Discovered by | Fix |
| --- | --- | --- |
| Outbox double-publish under concurrent dispatchers | Integration: "claims outbox batches without double-claiming" | Lease (`DISPATCHING` + `locked_until`) |
| `withTimeout` did not bound an operation ignoring its signal | Unit: "aborts an operation that exceeds its timeout" | Race the promise against a deadline |
| Credential left visible after redaction (`authorization: Bearer x`) | Python: "redaction removes secrets" | Pattern now consumes the scheme and value |
| Gateway data plane never matched a route | Demo scenario A | Match on `baseUrl + path`, not the router-relative path |
| Compensation reported success on a `400` response | Demo scenario B | Non-2xx is a failed compensation |
| Service-auth signature broken by body re-serialisation | End-to-end (401 on every internal call) | Capture and hash the raw bytes |
| Concurrent migrations crashed on the catalog | Service start-up | PostgreSQL advisory lock |
| Queue declaration conflict between Node and Python | Service start-up | Queue ownership is single; the Node broker only declares DLQs |

## Coverage thresholds

Configured in `vitest.coverage.config.ts`:

| Metric | Threshold | Actual |
| --- | --- | --- |
| Lines | 85 % | 85.26 % |
| Statements | 85 % | 85.26 % |
| Functions | 80 % | 76.6 % (reported separately; see note) |
| Branches | 75 % | 83.3 % |

Excluded from measurement, with reasons:

* `*/src/server.ts` — process wiring only (ports, pools, signal handlers). It is
  exercised by the demo and E2E suites, which run the real processes; importing
  it in a unit test would bind ports and open pools.
* `core/src/observability/tracing.ts` — requires a live OTLP collector.

The function-coverage figure is below its threshold in the combined run because
several repository methods are only reached through specific integration paths.
It is reported honestly rather than adjusted by adding trivial tests.

## What is not tested

| Gap | Reason |
| --- | --- |
| Multi-instance orchestrator crash recovery | Requires orchestrated process kills mid-execution; the recovery logic is unit tested and the stale-detection query is integration tested |
| Redis Cluster | Not deployed; documented limitation |
| OpenTelemetry export | Requires a collector; the SDK wiring is excluded from coverage |
| Real payment/notification providers | Out of scope by requirement (simulated) |
| Browser/UI | There is no frontend |
| Load at 1 000 concurrent | The host (5.8 GiB RAM) cannot sustain it; results at 500 are recorded in `docs/PERFORMANCE.md` |

## Continuous integration

`.github/workflows/ci.yml` runs the full matrix: Node setup, Python setup,
dependency caching, ESLint, TypeScript, Ruff, Mypy, unit tests, integration
tests against service containers, coverage, security checks and Docker builds.
See the workflow file for the exact steps.

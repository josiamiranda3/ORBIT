# ORBIT — Final Engineering Audit

**Date:** 2026-12-05
**Type:** independent post-implementation audit
**Scope:** the whole repository and the running stack
**Method:** every claim below is tied to a command executed during this audit.
Where a claim was not executed, it says so and is classified accordingly.

This document supersedes `docs/FINAL_AUDIT.md` for audit purposes. That file
remains as the implementation-phase report; this one records what an independent
pass found, including six defects it missed.

---

## A. Executive Summary

ORBIT is a backend-only distributed platform in which six independent processes —
three Node/TypeScript, three Python/FastAPI — coordinate a four-step business
transaction across four databases without a distributed transaction. It is
**functional and verified locally**: the saga completes and compensates correctly,
survives dependency outages without losing state, hands an interrupted execution to
a surviving orchestrator, and emits metrics and traces that were checked against
live Prometheus and Jaeger.

It is **not production-proven**. It has never run on a GitHub runner (no remote
exists), its performance figures come from a shared laptop that was simultaneously
hosting eleven containers from unrelated projects, and several deployment-shape
limits are documented rather than solved.

**The audit found six additional defects beyond the seventeen recorded during
implementation, and fixed all six.** Two were HIGH or CRITICAL:

| # | Severity | Finding | Status |
| --- | --- | --- | --- |
| 1 | **HIGH** | Idempotent retries of proxied requests were rejected with 409 instead of replaying | Fixed, tested, verified live |
| 2 | **CRITICAL** | A *paused* Redis hung the gateway indefinitely instead of degrading | Fixed, tested, verified live |
| 3 | **HIGH** | Services started in production with the committed development JWT secret | Fixed, tested, verified live |
| 4 | **MEDIUM** | Every 429 was recorded under a constant `unmatched` route, so the dashboard panel was empty | Fixed, tested, verified live |
| 5 | **MEDIUM** | Three CI steps could never fail (silent no-ops) | Fixed, validated |
| 6 | **LOW** | `.gitignore` missed `*.pem`, `*.key`, `*.p12`, `*.pfx`, `id_rsa*` | Fixed |

The most consequential finding is #2: it is the difference between a system that
degrades and one that stops, and no unit test would have caught it — it required
pausing a real container.

---

## B. Architecture Audit

### Independence

The six processes were verified as separate OS processes bound to distinct ports,
started and stopped independently, with no in-process sharing.

| Process | Runtime | Port | Independent DB | Verified |
| --- | --- | --- | --- | --- |
| `api-gateway` | Node 24 / TypeScript | 18080 | `orbit` (control plane) | Yes — health, ready, `/metrics` |
| `service-registry` | Node 24 / TypeScript | 18081 | `orbit` (control plane) | Yes — health, ready, `/metrics` |
| `orchestrator` | Node 24 / TypeScript | 18082 | `orbit` (control plane) | Yes — health, ready, `/metrics` |
| `payment-service` | Python 3.12 / FastAPI | 18091 | `orbit_payment` | Yes — health, `/metrics` |
| `inventory-service` | Python 3.12 / FastAPI | 18092 | `orbit_inventory` | Yes — health, `/metrics` |
| `notification-service` | Python 3.12 / FastAPI | 18093 | `orbit_notification` | Yes — health, `/metrics` |

### Database boundaries

Verified by two independent methods:

1. **Configuration inspection** — each Python service defaults to its own database
   (`postgresql+asyncpg://…/orbit_payment|orbit_inventory|orbit_notification`).
2. **Cross-reference grep** — searching every Python service for references to
   another service's database or tables returns only `app.state.orbit` hits, which
   are dictionary lookups into that service's own state, not foreign table access.

Confirmed at runtime: `orbit_payment` holds 51 payments, `orbit_inventory` 34
reservations, `orbit_notification` 82 notifications, and the control-plane `orbit`
database holds 46 workflow executions — no table exists in more than one.

### Known boundary observation

The three Node services share the `orbit` database. This is a deliberate control-plane
decision (they are the control plane, not domain services) and is documented in
ADR 007, but it is a genuine asymmetry: a reviewer should know that only the three
*business* services are strictly database-isolated from each other.

---

## C. Functional Verification

Two harnesses were written for this audit rather than reusing the demonstration
scripts, so the checks are independent of the code they exercise.

### `tests/audit/functional-audit.ts` — 59/59 passed

| Area | Checks | Result | Notable coverage |
| --- | --- | --- | --- |
| API Gateway | 15 | 15 | Routing, path rewrite, JWT accept/reject, correlation propagation, request-id generation, idempotent replay, key-reuse conflict, concurrent rate limiting |
| Service Registry | 9 | 9 | Register, re-register idempotence, unsigned-write rejection, health-aware exclusion, deregister, discovery of a live service |
| Orchestrator | 9 | 9 | Cycle rejection (named in the error), unknown dependency, sequential + parallel DAG, execution and step persistence, idempotent execution, terminal-state cancellation refusal |
| Saga | 13 | 13 | Happy path, compensation, **state verified in the owning databases**, audit history |
| RabbitMQ | 11 | 11 | Durable queues, DLX arguments, four topic exchanges, bindings, publisher confirms |

Saga assertions read `orbit_payment`, `orbit_inventory` and `orbit_notification`
directly — the HTTP response is never taken as proof of business consistency:

- happy path: payment `CONFIRMED`, reservation `CONFIRMED`, notification `SENT`;
- compensation: reservation `RELEASED`, stock `available_quantity` restored and
  `reserved_quantity` back to 0, payment `REJECTED`, saga `COMPENSATED` with
  `failed_step = charge-payment`.

### Corrected harness defects

The first run reported 48/57. Six of the nine "failures" were defects in **my
harness**, not the product, and were corrected only after verifying the actual
contract:

| Reported failure | Reality |
| --- | --- |
| "requires auth" / "accepts JWT" 404 | Probed `/api/v1/workflows` through the gateway; that path is not a gateway route (correct 404). Retargeted at the gateway's own control plane. |
| "does not enforce rate limit" | Probed sequentially, capping the rate below the 200 rps budget. Made concurrent; 198–263 rejections observed. |
| "does not name the cycle" | Used step names `a`/`b`, violating `NAME_RE`'s 2-char minimum, so validation failed earlier for a different reason. |
| "stock not restored" | Asserted a positive delta, but reserve-then-release nets to zero by design. Rewritten to assert `reserved_quantity == 0` and no active reservation. |
| "saga not COMPENSATED" | Joined on the caller's correlation id, but the orchestrator generates its own. Joined via the execution's input instead. |

This is recorded rather than quietly fixed because an audit that never finds its
own mistakes is not credible.

### Audit ordering defect

During the final re-run, both harnesses briefly reported false failures for the
same reason: the functional audit's own 800-request rate-limit burst opens the
payment circuit breaker, and the checks that followed inherited an OPEN circuit
(503 `CIRCUIT_OPEN`). The failure audit hit the same thing when run immediately
afterwards (502 on a healthy upstream).

That is the system behaving correctly under abuse, not a product defect. Both
harnesses now wait for the breaker to close (functional) or poll for a 200
(failure) before asserting, so one audit no longer reports the state another left
behind.

### Demonstration scenarios

| Scenario | Result | Evidence |
| --- | --- | --- |
| A — healthy execution | Pass | `artifacts/reports/DEMO_EVIDENCE.md` |
| B — payment failure + compensation | Pass | Inventory DB shows `RELEASED` |
| C — circuit breaker lifecycle | Pass | `RESILIENCE_EVIDENCE.json`, 6/6 |
| D — discovery and exclusion | Pass | Registry API + DB |
| E — duplicate message handling | Pass | One ledger row |
| F — orchestrator crash handover | Pass | `RECOVERY_EVIDENCE.json`, 6/6 |

---

## D. Quality Report

Measured in this audit session.

| Gate | Command | Result |
| --- | --- | --- |
| Vitest unit | `npx vitest run` | **322 passed** |
| Vitest integration | `npx vitest run --config vitest.integration.config.ts` | **38 passed** |
| Pytest | `pytest tests/python -q` | **52 passed** |
| **Total automated** | — | **412** |
| Coverage | `npx vitest run --config vitest.coverage.config.ts --coverage` | **85.28 % lines**, 76.11 % branches, 84.36 % functions, thresholds met |
| ESLint | `npx eslint .` | exit 0 |
| TypeScript strict | `npx tsc -p tsconfig.json --noEmit` | exit 0 |
| Ruff lint | `ruff check services tests` | exit 0 |
| Ruff format | `ruff format --check services tests` | exit 0 |
| Mypy | shared + three services, `--explicit-package-bases` | exit 0 |

**Test count grew from 383 to 412** during this audit: 13 gateway tests (idempotency
regression, route labelling), 5 core tests (deadline, production secret guard), 3
Python tests (secret guard) and the audit harnesses.

### Tests that were too weak, and were strengthened

The pre-existing idempotency test asserted `expect([200, 201, 409]).toContain(status)`.
That accepted the exact bug the audit found. It now asserts the replay semantics
explicitly — `201`, `idempotent-replay: true`, and the identical payment id — plus
a second test covering the `res.send` path that was never exercised.

---

## E. Security Report

| Area | Finding | Severity | Status |
| --- | --- | --- | --- |
| Production secrets | Schema enforced only `min(16)`; the committed `change-me-dev-only-…` JWT secret was accepted in production, letting anyone who read the source forge tokens | **HIGH** | **Fixed** — guard in both runtimes refuses to boot |
| Secret files in VCS | `.gitignore` did not cover `*.pem`, `*.key`, `*.p12`, `*.pfx`, `id_rsa*` | LOW | **Fixed** |
| Hardcoded credentials | Four development placeholders duplicated across five scripts | LOW | **Fixed** — centralised in `scripts/dev-credentials.ts` with a production refusal helper |
| `.env` committed | Not committed; `.env.example` holds placeholders only | — | Verified clean |
| Log redaction | `authorization`, `cookie`, `x-api-key`, `x-service-auth`, `set-cookie`, `password`, `token`, `apiKey`, `secret`, `*.password` redacted. Live probe with a unique marker did not leak | — | Verified |
| Metrics leakage | Zero emails, UUIDs, bearer strings or entity ids in any `/metrics` label; route labels are templates (`:clientId`), not values | — | Verified |
| SQL injection | Two dynamic-SQL sites reviewed: column names are hardcoded literals with parameterised `$N` values; isolation level is a TypeScript union of three literals | — | No injection surface |
| Container security | Both images run as non-root `orbit` with healthchecks | — | Verified |
| Dependency advisories | **5 moderate**, all transitive through `@opentelemetry/resource-detector-gcp` (a GCP metadata detector ORBIT never calls) | MEDIUM | **Accepted, documented** |
| Service-to-service auth | HMAC over method, path, timestamp, nonce and raw body hash; unsigned registry writes rejected (verified: HTTP 401) | — | Verified |
| TLS / mTLS | Not implemented | MEDIUM | Documented limitation |
| JWT algorithm | HS256 with a shared secret | MEDIUM | Documented; RS256 + rotation is the upgrade path |

### The dependency decision, stated honestly

A `minimatch`/`glob` override was attempted to clear the five moderates. It
**raised two of them from moderate to HIGH**, so it was reverted rather than
shipped. `npm audit fix` would have removed `@vitest/coverage-v8` and most of the
TypeScript-ESLint tree, so it was not used either.

Five moderate advisories in a build-time transitive path, with no reachable attack
surface in ORBIT's own code, is a better state than two high-severity ones from a
forced override. This is a judgement call, recorded so a reviewer can disagree with
it deliberately.

---

## F. Infrastructure Report

Validated by inspection and by execution.

| Component | Version | Verified |
| --- | --- | --- |
| PostgreSQL | 16-alpine | Healthy; 4 databases created by `infra/postgres/init`; migrations applied automatically under an advisory lock |
| Redis | 7-alpine | Healthy; token bucket Lua, discovery cache, distributed lock |
| RabbitMQ | 4-management-alpine | Healthy; 9 production queues (3 work + 3 DLQ + 3 audit), 4 durable topic exchanges |
| Prometheus | latest | 7/7 targets up |
| Grafana | 11.3.0 | Dashboard `orbit-operations` provisioned into folder ORBIT, 17 panels, all queries executed |
| Jaeger | 1.62.0 | All 6 services registered as trace producers |
| Docker images | — | Both build; both start against live PostgreSQL, serve traffic, expose `/metrics`, shut down gracefully in ~1.1 s |

**Queue hygiene:** during the audit 342 leaked `it-*` queues were found on the
broker, left behind by integration tests that never cleaned up. The suites now
track and delete what they declare; verified by comparing the count before and
after a full integration run (9 → 9, production only).

---

## G. Observability Report

Three distinct levels, kept separate because conflating them is how projects
over-claim.

### Configured

Structured JSON logs with redaction and request/correlation/trace ids; 35 metric
families; OTel SDK with OTLP/HTTP exporter; Prometheus scrape config; Grafana
provisioning; provisioned dashboard JSON.

### Locally verified

| Capability | Evidence |
| --- | --- |
| Metrics endpoints | All six services expose `/metrics`; 35 families present in Prometheus |
| Scrape targets | 7/7 up — including the corrected host port range (the earlier config scraped container-internal `8080`, which belongs to another project) |
| Label cardinality | 2–28 series per family; no unbounded identifiers |
| Grafana queries | Every panel's PromQL executed against live Prometheus; 17/17 resolve |
| Trace propagation | 4/4 checks; 6/6 services export |
| Span structure | Single trace, 1 root at `api-gateway`, 20 child spans, **max depth 5**, crossing `api-gateway → payment-service → service-registry` |
| Dashboard rendering | **Not visually inspected.** Verified by provisioning the dashboard and running its queries; the visual layout was never opened in a browser |

### Externally verified

**Nothing.** No collector, Prometheus or Grafana instance outside this machine was
ever used. All observability evidence is local.

### Observability defect found

`gateway_requests_total{status="429"}` had zero series while the gateway was
rejecting hundreds of requests. The limiter runs before the route is resolved, so
the label was the constant `unmatched`, and only one of three rejection paths
recorded anything at all. Fixed with `labelForPath()`, which templates variable
segments to keep cardinality bounded. Verified live: 198 rejections now appear as
`{route="/payments",status="429"}`.

---

## H. Failure and Recovery Report

`tests/audit/failure-audit.ts` — **33/33 checks**, driven against real processes
and containers.

| # | Scenario | Method | Result |
| --- | --- | --- | --- |
| 1 | Payment service termination | Killed the real process | Gateway returns 5xx not 200, discovery excludes it, workflow reports `FAILED` (not success), reservation compensated; restart recovers without intervention |
| 2 | Redis interruption | `docker pause` (accepts TCP, never replies) | Gateway keeps serving, readiness reports degraded, `local-fallback` advertised, recovers |
| 3 | RabbitMQ interruption | `docker pause` | Sync requests unaffected, workflows still complete, outbox drains with **zero lost events** |
| 4 | Duplicate delivery | Same notification twice | Exactly one row; consumer ledger records the claim |
| 5 | Expired heartbeat | 5 s TTL, no heartbeat | Janitor marks `EXPIRED` + `UNHEALTHY`, excluded from discovery |
| 6 | Concurrent outbox dispatch | Two dispatchers racing | **No overlap** in claimed rows; each row claimed exactly once |

### The critical finding

Scenario 2 initially **failed catastrophically**: the gateway hung forever. A
paused server accepts the connection and never replies, so neither
`maxRetriesPerRequest` nor `try/catch` ever runs. Every Redis round-trip on a
request path is now wrapped in `withDeadline()`; a hung command rejects with
`InfrastructureTimeoutError` and the caller takes its existing fallback.

A second, related defect surfaced while fixing it: the `x-ratelimit-mode` header
was decided from a health flag polled every 5 s, so for several seconds after
Redis stopped answering the gateway claimed distributed mode while actually
serving from the local bucket. It now follows the limiter's own degraded flag.

---

## I. Performance Report

### Environment (the dominant caveat)

12 vCPU, **5.85 GiB RAM**, Windows 10, Docker Desktop/WSL2. Free RAM during runs:
0.05–1.30 GiB. The host also ran **11 containers from unrelated projects** —
verified by listing them. This is a shared development laptop.

### Measured — gateway overhead

| Condition | Throughput | p50 | p95 | Errors |
| --- | --- | --- | --- | --- |
| No tracing (median of 8 runs) | **~2 700 req/s** | 2.4–3.6 ms | 7–10 ms | 0 % |
| With tracing (median of 6 runs) | **~1 200 req/s** | 7–10 ms | 16–22 ms | 0 % |

### What is and is not established

- **Established:** tracing costs roughly **2.2× throughput** and doubles p50. This
  is a ratio measured with an *interleaved* A/B design (12+ paired samples, no
  overlap in any round), which controls for the host's memory drift. A naive
  sequential benchmark on this machine would have measured the drift instead.
- **Not established:** absolute throughput as a property of the design. Observed
  values for the identical configuration ranged 590–3 227 req/s across the session
  as free memory moved. **These numbers describe the laptop.**
- **Not measured:** 1 000 concurrent connections. The host could not sustain it.
- **Superseded:** the earlier `docs/PERFORMANCE.md` figures were measured without
  tracing enabled and without noting the external container load. They are retained
  with this caveat rather than deleted, since the methodology was sound.

Two benchmark runs were interrupted around round 3 by memory pressure killing the
services. Those rounds are shown as gaps, not dropped silently.

---

## J. CI/CD Report

**Status: BLOCKED BY EXTERNAL DEPENDENCY.**

`git remote -v` is empty and the repository has never been pushed. Per the audit
brief, no remote was invented and no public repository was created.

What was verified locally:

- YAML parses; 6 jobs with correct `needs` chains;
- every referenced script exists on disk (`scripts/*.ts`, `tests/**`, Dockerfiles,
  config files) — checked exhaustively;
- every command in the `static-analysis` job was executed and passes;
- `npm ci` succeeds against the committed lockfile;
- CI service containers declared for `integration-tests` (all three dependencies)
  and `tracing` (Jaeger).

### Three CI defects found and fixed

All three were steps that **could never fail**, which manufactures confidence:

1. **`e2e` / "Wait for infrastructure"** — looped 40 times, printed "waiting…" when
   a container *was* healthy, never broke out and never failed. Replaced with a
   readiness checker (`.github/scripts/check-infra.mjs`) that fails with logs.
2. **Two readiness loops** (`integration-tests`, `docker-build`) — retried 30–40
   times then fell through silently. Both now exit non-zero.
3. **`CREATE DATABASE … || true`** — swallowed connection failures as well as the
   expected "already exists". Now creates idempotently and asserts reachability.

The remaining `|| true` occurrences are all teardown steps, where suppressing the
exit code is correct.

`docs/GITHUB_PUBLICATION.md` documents the exact publication procedure, what each
job proves, and the known first-run risks.

---

## K. Documentation Updated

| Document | Change |
| --- | --- |
| `README.md` | Three embedded Mermaid diagrams (architecture, saga, delivery guarantees); corrected test/coverage figures; portfolio links |
| `docs/FINAL_ENGINEERING_AUDIT.md` | **New** — this document |
| `docs/PORTFOLIO.md` / `.pt-BR.md` | **New** — English and Portuguese portfolio descriptions |
| `docs/GITHUB_PUBLICATION.md` | **New** — publication procedure and first-run risks |
| `docs/PERFORMANCE_TRACING_COST.md` | **New** — tracing cost measurement and method |
| `docs/PERFORMANCE.md` | Added the tracing-cost section and cross-link |
| `docs/IMPLEMENTATION_STATUS.md` | Corrected figures; six new defects recorded |
| `docs/FINAL_AUDIT.md` | Corrected figures |

---

## L. Component Status

Exactly one classification per component.

### IMPLEMENTED AND VERIFIED

| Component | Evidence |
| --- | --- |
| API Gateway | 15/15 audit checks; idempotency, rate limiting, auth, correlation, 5xx-on-dead-upstream |
| Service Registry | 9/9 audit checks; registration, TTL expiry, health machine, discovery exclusion |
| Service Discovery | Cached, invalidated, health-aware; verified in scenarios D and the failure audit |
| Orchestration Engine | 9/9 audit checks; DAG, cycles, parallel, persistence, idempotent execution |
| Saga orchestration | 13/13 audit checks, state verified in three owning databases |
| Transactional outbox | Concurrent dispatch, lease safety, drain after outage, zero loss |
| RabbitMQ messaging | 11/11 audit checks; durability, DLX, confirms, redelivery, dedup |
| Distributed lock | Fencing tokens, ownership-checked release; unit tested |
| Circuit breaker | 6/6 live assertions against a stopped process |
| PostgreSQL integration | 4 databases, advisory-locked migrations, parameterised queries |
| Redis integration | Rate limiter, cache, lock — now deadline-bounded |
| JWT / API key / HMAC / RBAC | Unit tested; unsigned registry writes rejected live |
| Structured logging and redaction | Live marker probe; zero leakage |
| Prometheus metrics | 35 families, bounded cardinality, 7/7 targets |
| Grafana dashboard | Provisioned; all 17 panel queries executed |
| OpenTelemetry tracing | 4/4; 6/6 services; one trace across 3 services, depth 5 |
| Docker images | Built, started, served traffic, graceful shutdown |
| Demo scenarios A–F | All pass with recorded evidence |
| Documentation | README (18/18 required elements), 8 ADRs, 12 diagrams, 33 docs |
| Automated test suite | 412 tests, 85.28 % coverage, all gates clean |

### IMPLEMENTED — PARTIALLY VERIFIED

| Component | What is missing |
| --- | --- |
| Crash recovery | Verified with an *injected* abandoned execution (RUNNING row, stale heartbeat) and a real second process — but not by killing a real process mid-workflow |
| Performance characteristics | Measured, but only on a memory-starved host shared with unrelated load; absolute values are not transferable |
| Grafana visual layout | Queries verified; the dashboard was never opened in a browser |

### IMPLEMENTED — NOT VERIFIED

| Component | Reason |
| --- | --- |
| mTLS between services | Not implemented; documented as a limitation |
| RS256 + key rotation | Not implemented; HS256 shared secret is the current design |
| Kubernetes manifests | Out of scope by design; deployment is Docker Compose |

### BLOCKED BY EXTERNAL DEPENDENCY

| Component | Blocker |
| --- | --- |
| GitHub Actions execution | No git remote. Workflow validated locally only. |
| 1 000-concurrency benchmark | Host has 5.85 GiB RAM; cannot sustain it |
| Production capacity claims | No production environment exists |

### NOT IMPLEMENTED

| Component | Note |
| --- | --- |
| Frontend / UI | Excluded by the brief |

---

## M. Evidence Index

| Artifact | Contents |
| --- | --- |
| `artifacts/reports/FUNCTIONAL_AUDIT.json` | 59 checks with area, severity and detail |
| `artifacts/reports/FAILURE_AUDIT.json` | 33 failure-scenario checks |
| `artifacts/reports/AB_TRACING.json` | Every A/B tracing sample and the medians |
| `artifacts/reports/DEMO_EVIDENCE.md` | Scenario results |
| `artifacts/reports/RESILIENCE_EVIDENCE.json` | Circuit-breaker assertions |
| `artifacts/reports/RECOVERY_EVIDENCE.json` | Crash-handover assertions |
| `artifacts/reports/TRACING_EVIDENCE.json` | Trace availability and cross-service span |
| `artifacts/reports/load-*.json` | Individual load-test runs |
| `artifacts/logs/` | Service and supervisor logs |

Audit harnesses (re-runnable):

```bash
npx tsx tests/audit/functional-audit.ts     # 59 checks
npx tsx tests/audit/failure-audit.ts        # 33 checks, stops real processes
npx tsx scripts/verify-tracing.ts           # 4 checks, needs Jaeger
node --import tsx tests/load/ab-tracing.ts  # tracing-cost A/B
```

---

## N. Audit Commits

| Commit | Change |
| --- | --- |
| `d640d62` | Fix idempotency replay for proxied responses; add functional audit harness |
| `c3e1350` | Bound Redis calls with a deadline; fix degraded-mode reporting |
| `2e31047` | Fix CI steps that could never fail; add publication procedure |
| `d84439f` | Attribute rate-limit rejections to a real route label |
| `ab18fe2` | Refuse committed development secrets in production |
| `4f610f2` | Measure what OpenTelemetry tracing costs |

---

## O. Honest Assessment

**What this project demonstrates convincingly:** the design and implementation of
the hard parts of distributed coordination — saga compensation with verified
business state, a correct transactional outbox, at-least-once delivery with
idempotent consumers, health-aware discovery, and deterministic recovery from an
abandoned execution. The failure audit is the strongest evidence, because it
required stopping real processes and reading real databases rather than asserting
against mocks.

**What it does not demonstrate:** production readiness. There is no CI run, no
load test beyond a memory-starved laptop, no multi-node Redis, no mTLS, and no
deployment beyond a single-host Compose file. Those are stated as limits, not
gaps to be discovered.

**What the audit itself demonstrates:** the ability to find defects in one's own
work — six of them, two severe — to distinguish harness bugs from product bugs
rather than blaming the code, and to revert a dependency "fix" that made things
worse instead of shipping it because it turned an audit number green.

The most useful engineering judgement exercised here was restraint: not inventing
a git remote, not quoting the 3 227 req/s run as though it were representative, and
not declaring the 20 s discovery-exclusion check a product failure when it was a
timing assumption in the test.

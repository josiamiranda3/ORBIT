# ORBIT — Fault Tolerance

## Failure taxonomy

Every error carries an explicit classification. The whole resilience stack —
retries, breakers, saga policy — branches on this rather than on message strings.

| Class | Retryable | Typical cause | Correct response |
| --- | --- | --- | --- |
| `TRANSIENT` | yes | Upstream 503, temporary overload | Retry with backoff |
| `TIMEOUT` | yes | Deadline exceeded | Retry (if idempotent) |
| `INFRASTRUCTURE` | yes | Connection refused, DNS failure, pool exhausted | Retry, then open the breaker |
| `VALIDATION` | no | Malformed payload | Return 400; do not retry |
| `AUTHENTICATION` | no | Missing/expired credential | Return 401; do not retry |
| `AUTHORIZATION` | no | Role lacks permission | Return 403; do not retry |
| `NOT_FOUND` | no | Unknown resource | Return 404 |
| `CONFLICT` | no | State conflict, duplicate | Return 409 |
| `RATE_LIMITED` | yes (with `Retry-After`) | Quota exhausted | Honour the header |
| `PERMANENT` | no | Business rule rejection | Surface to the caller |

Retrying a `VALIDATION` or `AUTHORIZATION` failure is worse than useless: it
consumes the retry budget, delays the honest error, and — if the breaker counted
it — could eject a healthy service.

## Retry strategy

**Exponential backoff with equal jitter.**

```
delay(n) = min(initialDelay * multiplier^(n-1), maxDelay)
delay(n) = delay(n)/2 + random() * delay(n)/2    // equal jitter
```

Equal jitter (rather than full jitter) keeps a predictable lower bound, so a
transient blip is retried promptly, while the random upper half prevents a fleet
of clients from retrying in lockstep.

| Context | Attempts | Initial | Max | Notes |
| --- | --- | --- | --- | --- |
| Gateway proxy | 2 (route policy) | 50 ms | 500 ms | Idempotent methods or explicit idempotency key only |
| Workflow step | 1–3 (definition) | 100 ms | 1–2 s | Per-step policy in the definition |
| Saga compensation | 3 | 100 ms | 2 s | Non-retryable classifications stop immediately |
| Registry registration | 5 | 250 ms | 4 s | Startup only; never blocks serving |

`maxElapsedMs` bounds the total time spent across attempts, which matters for a
request with a 5-second budget.

## Timeouts

Timeouts exist at every hop, and each layer's timeout is **shorter** than the one
above it:

```mermaid
flowchart LR
    A[Gateway route: 5s] --> B[Step timeout: 5s]
    B --> C[HTTP client: step timeout]
    C --> D[Service handler: statement timeout 10s]
    A --> E[Upstream fetch abort at route timeout]
```

A timeout does not merely abort a promise: it aborts the underlying socket
(`AbortSignal`), so the connection is returned instead of lingering. An
operation that ignores the signal is still bounded, because the deadline is a
race, not an advisory.

## Load shedding

| Mechanism | Protects against |
| --- | --- |
| Rate limiting (token bucket, 3 layers) | Request floods |
| Prefetch limits | Consumer overload |
| Connection pool caps | Database exhaustion |
| Step concurrency limits | Orchestrator overload |
| Request body limit | Memory exhaustion |
| Breakers | Cascading failure |

Backpressure is preferred to queueing: when the system is saturated, rejecting
fast with `429`/`503` is more useful than accepting work that will time out.

## Failure scenarios and expected behaviour

| Scenario | Expected behaviour | Verified by |
| --- | --- | --- |
| A service instance dies | Probes eject it; gateway stops routing; recovery on return | `demo-resilience.ts`, scenario D, integration prober test |
| A service (all instances) down | Breaker opens; `503` in ~5 ms; saga compensates | `demo-resilience.ts`, engine tests |
| A step times out | Step fails with `TIMEOUT`; retried per policy; then compensation | engine tests |
| Payment declines (business) | `expect` fails → `BUSINESS_REJECTED`; no retry; compensation | scenario B |
| Compensation fails | Retried 3×; saga `COMPENSATION_FAILED`; operator retry available | engine tests |
| RabbitMQ down | Outbox retains events; state unchanged; publishes on return | outbox tests |
| Redis down | Rate limiting degrades to local buckets; registry skips cache | rate limiter tests |
| PostgreSQL down | Readiness `NOT_READY`; no silent data loss | design |
| Duplicate message | Deduplicated by `processed_messages` | broker integration, scenario E |
| Duplicate HTTP request | Idempotency key returns the stored response | gateway tests |
| Orchestrator crash mid-execution | Recovery resumes from persisted state | recovery tests |
| Two orchestrators race | CAS loses the race; one advances | integration CAS test |

## Isolation boundaries

```mermaid
flowchart TB
    subgraph Independent
        P[Payment DB]
        I[Inventory DB]
        N[Notification DB]
    end
    subgraph Shared["Shared platform state"]
        O[(orbit DB)]
        R[(Redis)]
        M{{RabbitMQ}}
    end
    P -.->|no FK, no join, no shared session| I
    I -.->|no FK, no join| N
```

A failure in one business database cannot corrupt another. The shared pieces are
platform infrastructure, and each has a documented degradation mode.

## What is *not* fault tolerant (and why)

| Component | Behaviour | Rationale |
| --- | --- | --- |
| PostgreSQL | Platform not ready | It is the source of truth; serving without it would mean inventing state |
| Registry | Gateway serves stale discovery for 30 s, then fails | After 30 s, routing on old data is more dangerous than failing |
| Single Redis | Locks and rate limits degrade | Documented limitation; Redis Cluster requires script changes (key slots) |
| In-process provisioning cache | Service-auth nonce cache is per process | Documented; a shared nonce store is required for horizontal scale-out |

Listing these is the point: a fault-tolerance document that claims everything is
tolerant is not describing reality.

## Testing the failures

Automated:

```bash
npm test                                                    # unit, deterministic clocks
npx vitest run --config vitest.integration.config.ts        # real infra
pytest tests/python -q                                      # service-level validation
```

Demonstrated against the running system:

```bash
npx tsx scripts/demo-resilience.ts   # stop/start a real service, observe the breaker
npx tsx scripts/demo-scenarios.ts    # A–E, including payment failure and DLQ
```

The resilience demo asserts six distinct properties of the breaker lifecycle; it
is not a smoke test that prints log lines.

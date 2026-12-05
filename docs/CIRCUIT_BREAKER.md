# ORBIT — Circuit Breaker

## Purpose

A circuit breaker converts a downstream outage into a fast, local failure
instead of a slow, cascading one. Without it, every request to a dead service
waits for a timeout, exhausts the caller's connection pool, and turns one broken
dependency into a broken platform.

## States

```mermaid
stateDiagram-v2
    [*] --> CLOSED
    CLOSED --> OPEN: failures >= threshold within window
    OPEN --> HALF_OPEN: recovery timeout elapsed
    HALF_OPEN --> CLOSED: successThreshold consecutive successes
    HALF_OPEN --> OPEN: probe fails
    CLOSED --> CLOSED: success resets the failure window
```

| State | Behaviour | Encoded value in `circuit_breaker_state` |
| --- | --- | --- |
| `CLOSED` | Calls pass through; failures are counted | 0 |
| `OPEN` | Calls fail immediately with `CircuitOpenError`, no socket opened | 2 |
| `HALF_OPEN` | A limited number of probes are admitted; the rest fail fast | 1 |

## Configuration

| Option | Default (gateway) | Meaning |
| --- | --- | --- |
| `failureThreshold` | 5 | Failures within the window that trip the breaker |
| `failureWindowMs` | 10 s | Sliding window for counting |
| `recoveryTimeoutMs` | 10 s | Time in `OPEN` before probing |
| `successThreshold` | 2 | Consecutive probe successes required to close |
| `halfOpenMaxCalls` | 1 | Concurrent probes admitted while `HALF_OPEN` |

Per-target overrides are supported through `CircuitBreakerRegistry`'s second
argument, so a slow service can use a longer recovery window than a fast one.

## Why a sliding window, not a counter

A plain consecutive-failure counter stays open after a single bad minute has
passed. The window means old failures age out: two failures at 10:00 and three at
10:01 do not sum with three failures at 09:00 to open the circuit if the window
is 10 seconds. This is the difference between "the service is broken now" and
"the service was broken once".

## Failure classification

Only **retryable** failures count:

| Failure | Counted? | Why |
| --- | --- | --- |
| 5xx, connection refused, timeout | yes | Outage signal |
| 4xx validation | no | The service is healthy and answering |
| 401/403 | no | Credential problem; retrying would not help and would mask a config error |
| Business rejection (`expect` failed) | no | A correct answer, not an outage |

Counting a validation error would let a buggy client open the circuit for every
other client — a self-inflicted outage.

## Where it is used

| Component | Target | Effect |
| --- | --- | --- |
| Gateway (data plane) | Each proxied service | Fast `503 CIRCUIT_OPEN` |
| Gateway (control plane) | Service registry discovery | Falls back to the stale cache |
| Orchestrator | Each step's target service | Step fails fast, saga compensates |

The gateway and orchestrator share one `CircuitBreakerRegistry` per process, so a
service that is failing for the gateway is also failing for the orchestrator. Two
independent opinions about the same outage is how inconsistent behaviour happens.

## Avoiding retry amplification

Retries and breakers interact badly if every layer retries. ORBIT's rule:

* **Only the caller retries.** A proxied request is retried by the gateway; the
  orchestrator retries a step per its own policy; the services never retry an
  inbound request.
* **Retry only when safe.** Idempotent methods, or a request that carries an
  idempotency key.
* **Do not retry into an open circuit.** If the breaker is open, the retry would
  fail identically and only add latency.

The result: one retry budget per logical operation, with a single owner.

## Observed lifecycle (verified)

`scripts/demo-resilience.ts` controls the payment service process and asserts the
full cycle against the real gateway:

```
1. healthy call              -> HTTP 200 in 67ms (breaker CLOSED)
2. stopping payment-service...
3. 8 failing calls           -> 502,502,503,503,503,503,503,503; breaker OPEN
4. call while OPEN           -> HTTP 503 (CIRCUIT_OPEN) in 4ms
5. waiting for recovery timeout (10s)...
6. probe after timeout       -> HTTP 503; breaker OPEN
7. restarting payment-service...
8. after recovery            -> HTTP 200; breaker CLOSED
```

Two details worth noting:

* Step 4 answers in ~4 ms. An open breaker does not touch the network; the
  latency difference between 4 ms and a 5-second timeout is the entire point.
* Step 6 shows the probe being **rejected by the upstream** and the breaker
  correctly re-opening. `HALF_OPEN` does not mean "recovered"; it means "testing".
  Only step 8, after the success threshold, closes it.

## Implementation notes

* The decision path (`acquire`) is synchronous: the gateway must decide before
  allocating a connection.
* `acquire()` returns a token that **must** be passed to `onSuccess`/`onFailure`
  in a `finally`. Leaking a half-open probe token permanently reduces the allowed
  concurrency.
* Non-retryable failures release the probe token without counting, so a probe
  answered with a 400 does not keep the breaker stuck.
* `snapshot()` exposes counters for metrics and tests without mutating state.

## Testing

`packages/core/test/core.test.ts` covers, deterministically with an injected
clock:

| Test | Assertion |
| --- | --- |
| healthy service | stays `CLOSED` over 10 calls |
| consecutive failures | opens at the threshold |
| calls while open | `CircuitOpenError`, no upstream call |
| non-retryable failures | never opens |
| full recovery | `OPEN → HALF_OPEN → CLOSED` with the success threshold |
| concurrent probes | second probe rejected while the first is in flight |
| failing probe | re-opens |
| old failures | age out of the window |

The integration/demo path (`scripts/demo-resilience.ts`) proves the same
behaviour against a real socket, with the process actually stopped.

# ORBIT — Orchestration Engine

## What it does

The engine takes a declarative workflow definition, validates it, and executes
its steps against registered services while persisting every state change. It is
the component that turns a set of independent services into a business
transaction — and the component that cleans up when that transaction fails.

## Definition language

```jsonc
{
  "name": "order-fulfillment",
  "version": 1,
  "timeoutMs": 60000,
  "concurrency": 4,
  "steps": [
    {
      "name": "reserve-stock",
      "type": "SERVICE_CALL",
      "service": "inventory-service",
      "operation": "reserve-stock",
      "path": "/reservations",
      "method": "POST",
      "dependsOn": [],
      "input": {
        "order_id": { "$ref": "$.input.orderId" },
        "items": { "$ref": "$.input.items" }
      },
      "timeoutMs": 5000,
      "retry": { "maxAttempts": 2, "initialDelayMs": 100, "maxDelayMs": 1000, "backoffMultiplier": 2, "jitter": true },
      "sagaParticipant": true,
      "compensation": {
        "service": "inventory-service",
        "operation": "release-reservation",
        "path": "/internal/v1/inventory/compensate",
        "method": "POST",
        "idempotent": true
      },
      "onFailure": "COMPENSATE"
    }
  ]
}
```

### Why a closed DSL

The client sends **data**, never code. There is no expression evaluator, no
template language, no `eval`. Two mechanisms replace it:

* **References** — `{"$ref": "$.input.x"}`, `{"$ref": "$.steps.<name>.output.data.id"}`.
  Resolution is a plain key/index walk with no side effects.
* **Conditions** — a closed predicate grammar: `all`, `any`, `not`, and
  `{ref, op, value}` where `op ∈ {eq, ne, gt, gte, lt, lte, in, notIn, exists, matches}`.

A malicious definition can only choose *which pre-registered operation* to call
on *which registered service*. It cannot reach the filesystem, the network, or
another tenant's data beyond what the service's own authorization allows.

## Validation

```mermaid
flowchart LR
    A[POST /workflows] --> B[Zod structural schema]
    B -->|fail| X[400 with field paths]
    B --> C[Referential checks: unknown deps, self-deps, duplicates]
    C -->|fail| X
    C --> D[Require service/path/operation on SERVICE_CALL]
    D -->|fail| X
    D --> E[Compensation must differ from the compensated operation]
    E -->|fail| X
    E --> F[Kahn topological sort]
    F -->|cycle| G[400 listing the cycle nodes]
    F --> H[Layers computed]
    H --> I[Checksum + persist]
```

Definitions are **immutable per version**: registering `v1` twice with the same
content is idempotent; registering `v1` with different content is a
`409 DEFINITION_VERSION_CONFLICT`. A running execution keeps the definition it
started with, even after a new version is registered.

## Execution

```mermaid
flowchart TB
    A[CREATED] --> B[PENDING]
    B --> C[RUNNING]
    C --> D{Topological layer N}
    D --> E[Run ready steps concurrently]
    E --> F{Outcome}
    F -->|all succeeded| G{More layers?}
    G -->|yes| D
    G -->|no| H[COMPLETED]
    F -->|step failed| I{Failure policy}
    I -->|FAIL / SKIP_REMAINING| J[FAILED]
    I -->|COMPENSATE| K[COMPENSATING]
    K --> L[Compensate in reverse order]
    L -->|all compensated| M[Saga COMPENSATED, execution FAILED]
    L -->|any failed| N[Saga COMPENSATION_FAILED, execution FAILED]
```

### Layers and concurrency

The dependency graph is reduced to layers; steps inside a layer have no
dependency on each other and may run in parallel, bounded by
`min(definition.concurrency, ORCHESTRATOR_MAX_CONCURRENCY)`.

A step is only executed when every dependency's status is `SUCCEEDED` or
`SKIPPED`. A dependency that `FAILED` makes the dependent step `SKIPPED` — the
engine never runs a step on a broken precondition.

### Step execution details

1. **Condition** (if present) — evaluated against the scope; false → `SKIPPED`.
2. **Input resolution** — every `$ref` resolved against `$.input`, `$.context`
   and `$.steps`.
3. **Saga registration** — for `sagaParticipant` steps, the participant row is
   written **before** the call, so a crash mid-call is detectable.
4. **Invocation** — with a hard timeout, correlation headers and a deterministic
   idempotency key `exec:<executionId>:<stepName>`.
5. **Post-condition** (`expect`) — a `2xx` response can still be a business
   rejection. The contract is re-evaluated against the response; false turns the
   step into a business failure.
6. **Persistence** — the step row is updated before the next layer starts.

### The `expect` contract

This is the mechanism that makes Scenario B work. The payment service answers
`201 CREATED` with `{"status": "REJECTED"}` — correct HTTP semantics for "I
recorded a payment attempt and it was declined", but a failure for the order.

```jsonc
"expect": { "ref": "$.steps.charge-payment.output.data.status", "op": "eq", "value": "CONFIRMED" }
```

Without it, the engine would see `2xx` and continue to confirm inventory for an
order that was never paid.

## Retry policy

Per step, with exponential backoff and full jitter:

| Field | Meaning |
| --- | --- |
| `maxAttempts` | Total attempts including the first |
| `initialDelayMs` | First backoff |
| `maxDelayMs` | Cap |
| `backoffMultiplier` | Growth factor |
| `jitter` | Equal jitter (half fixed, half random) |

Only **retryable** failures are retried. The classifier reads the error's
`retryable` flag, which is derived from the failure class:

| Class | Retryable | Example |
| --- | --- | --- |
| `TRANSIENT` | yes | 503 from an upstream |
| `TIMEOUT` | yes | Step deadline exceeded |
| `INFRASTRUCTURE` | yes | Connection refused |
| `VALIDATION` | no | 400 from the service |
| `AUTHENTICATION` / `AUTHORIZATION` | no | 401/403 |
| `BUSINESS_REJECTED` | no | `expect` failed |
| `PERMANENT` | no | 422, business rule |

Retrying a validation error cannot succeed and only delays the failure.

## Cancellation

`POST /api/v1/workflows/{name}/cancel` sets `cancel_requested_at`. The engine
checks it:

* between layers (always),
* before starting each step.

A cancelled execution transitions to `CANCELLED`; steps that never ran are
marked `CANCELLED`. Cancelling a terminal execution returns `409` — the state
machine has no edge out of `COMPLETED`/`FAILED`/`CANCELLED`.

Cancellation is **cooperative**, not preemptive: a step already in flight runs to
completion or timeout. Preempting an HTTP call would leave the remote side in an
unknown state, which is the opposite of what cancellation is for.

## Persistence and recovery

Every mutation is a compare-and-swap:

```sql
UPDATE workflow_executions
   SET status = $3, version_lock = version_lock + 1, ...
 WHERE id = $1 AND version_lock = $2
RETURNING *;
```

A `null` result means another instance advanced the row first. The engine treats
that as a lost race (not an error) and re-reads the authoritative state.

The orchestrator writes a heartbeat while running. A recovery loop
(`RecoveryService`) scans for executions whose heartbeat is older than
`ORCHESTRATOR_RECOVERY_STALE_SECONDS` and resumes them from their persisted step
state:

* steps already `SUCCEEDED` are not re-executed,
* the execution is re-driven from the first non-succeeded layer,
* recovery attempts are counted (`attempt`) so a poison execution cannot loop
  forever.

Recovery is **at-least-once**: a crash between "the remote service committed" and
"the step row was updated" replays the step. That is safe because every
invocation carries a deterministic idempotency key and every service operation
is idempotent by contract. This is stated plainly rather than papered over.

## Execution history

`GET /api/v1/executions/{id}` returns the execution, its steps (with attempt
counts, durations, inputs, outputs and errors) and the saga, if any. That is the
audit trail an operator needs after an incident, and it is produced by the same
rows the engine used to decide what to do — not a separate log that could drift.

## API

| Method | Path | Permission |
| --- | --- | --- |
| `POST` | `/api/v1/workflows` | `workflows:write` |
| `GET` | `/api/v1/workflows` | `workflows:read` |
| `GET` | `/api/v1/workflows/{name}` | `workflows:read` |
| `POST` | `/api/v1/workflows/{name}/execute` | `workflows:execute` |
| `POST` | `/api/v1/workflows/{name}/cancel` | `workflows:cancel` |
| `GET` | `/api/v1/workflows/{name}/executions` | `executions:read` |
| `GET` | `/api/v1/executions` | `executions:read` |
| `GET` | `/api/v1/executions/{id}` | `executions:read` |
| `POST` | `/api/v1/operations/recovery/run` | `admin:all` |
| `GET` | `/api/v1/operations/stats` | `monitoring:read` |

Execution accepts an `idempotencyKey`: replaying it returns the existing
execution instead of starting a second saga.

## Metrics

| Metric | Type | Labels |
| --- | --- | --- |
| `workflow_executions_total` | counter | `workflow`, `status` |
| `workflow_execution_duration_seconds` | histogram | `workflow`, `status` |
| `orchestrator_active_workflows` | gauge | `status` |
| `saga_compensations_total` | counter | `outcome` |
| `outbox_pending_events` | gauge | `producer` |
| `circuit_breaker_state` | gauge | `target` |

Workflow *names* are bounded (registered definitions), so they are safe labels.
Execution ids are never labels.

## Testing

* `test/domain.test.ts` — state machine matrix, definition validation, cycle
  detection, reference resolution, condition grammar.
* `test/engine.test.ts` — real execution through a stateful in-memory repository:
  sequential and parallel layers, retries, business rejection, compensation,
  compensation failure, cancellation, step skipping, path interpolation.
* `test/routes.test.ts` — HTTP contract, RBAC, pagination, recovery trigger,
  compensation retry.
* `tests/integration/*` — CAS races, outbox leasing, saga persistence, stale
  execution discovery against PostgreSQL.

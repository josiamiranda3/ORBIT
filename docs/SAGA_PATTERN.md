# ORBIT — Saga Pattern

## Why a saga

The order workflow spans three databases: inventory owns stock, payment owns
charges, notification owns messages. There is no transaction that can atomically
cover them, and there will never be one: two-phase commit across independently
owned databases is operationally fragile and couples availability.

A saga splits the work into local transactions, each paired with a **compensating
action** that logically undoes it. ORBIT implements the orchestration variant:
the orchestrator decides the order, records each outcome, and drives
compensation on failure.

## Database rollback vs business compensation

This distinction is the core of the pattern and is frequently blurred. They are
not the same thing.

| | Database rollback | Business compensation |
| --- | --- | --- |
| Scope | One transaction, one database | Several transactions, several databases |
| Timing | Immediate, synchronous | Later, asynchronous, over the network |
| Guarantee | Atomic — it always happens | Best-effort — it can fail |
| Inverse of | Uncommitted work | A *committed* fact |
| Effect on history | The work never happened | Both the action and its reversal are recorded |
| Identifier state | Unchanged | New ids/timestamps; audit rows remain |

When the inventory service commits a reservation, that reservation **exists**.
No later operation can make it not have existed. Releasing it performs the
opposite business act: it creates a release event and returns the quantity. A
customer inspecting the audit trail will see both.

That is why a saga needs a fourth state most implementations omit:
`COMPENSATION_FAILED`. Assuming compensation always succeeds is assuming the
network does not fail at the worst moment.

## State machine

```mermaid
stateDiagram-v2
    [*] --> STARTED
    STARTED --> RUNNING
    STARTED --> COMPENSATING: first step fails
    RUNNING --> COMPLETED: all participants succeeded
    RUNNING --> COMPENSATING: a participant failed
    COMPENSATING --> COMPENSATED: every compensation succeeded
    COMPENSATING --> COMPENSATION_FAILED: at least one failed
    COMPENSATION_FAILED --> COMPENSATING: operator retry
    COMPLETED --> [*]
    COMPENSATED --> [*]
    COMPENSATION_FAILED --> [*]: or retried
```

| State | Meaning |
| --- | --- |
| `STARTED` | Saga row created, no participant executed yet |
| `RUNNING` | At least one participant is executing or has completed |
| `COMPENSATING` | Compensation in progress (persisted, so a crash is visible) |
| `COMPENSATED` | Every completed participant was compensated |
| `COMPLETED` | The forward path succeeded; nothing to compensate |
| `FAILED` | Failed with no compensation to run |
| `COMPENSATION_FAILED` | At least one compensation exhausted its retries |

## Flow

```mermaid
sequenceDiagram
    autonumber
    participant O as Orchestrator
    participant I as Inventory
    participant P as Payment
    participant DB as Orchestrator DB

    O->>DB: execution RUNNING, saga STARTED
    O->>I: POST /reservations
    I-->>O: 201 reservationId
    O->>DB: saga_step reserve COMPLETED (response stored)
    O->>P: POST /payments
    P-->>O: 201 status=REJECTED
    Note over O: expect contract fails -> business failure
    O->>DB: saga COMPENSATING, failedStep=charge-payment
    O->>I: POST /internal/v1/inventory/compensate (reservationId)
    I-->>O: 200 RELEASED
    O->>DB: compensation_record SUCCEEDED
    O->>DB: saga COMPENSATED, execution FAILED
```

Note the ordering: the participant row is written **before** the call and updated
after, so a crash between the two leaves a `RUNNING` participant that recovery
can find.

## Compensation rules

1. **Reverse order.** Compensation runs from the last completed participant
   backwards. Undoing in forward order can violate dependencies (releasing stock
   before refunding a charge on that stock is at best meaningless).
2. **Only completed participants.** A participant that never started has nothing
   to undo; one that failed may have partial effects, which the service itself
   owns.
3. **Idempotent by construction.** Each compensation carries
   `saga:<sagaId>:<step>:compensate` as its idempotency key, and the service's
   endpoint is idempotent (releasing an already-released reservation succeeds
   without touching stock again).
4. **Bounded retries.** Default 3 attempts with exponential backoff; a
   non-retryable classification stops immediately.
5. **Non-2xx means not compensated.** A compensation that answers `4xx` did not
   do the work. It is recorded as failed. (An earlier iteration of this code
   treated any completed HTTP exchange as success; the demo scenario caught it,
   and the regression is now covered.)
6. **Failure is terminal and visible.** Exhausting retries produces
   `COMPENSATION_FAILED`, which requires an operator — not a silent success.

## Payload resolution

A compensation needs identifiers that only exist after the forward step ran (the
reservation id, the payment id). The engine stores the participant's **response**
and resolves the compensation payload at compensation time:

```jsonc
// definition
"compensation": { "operation": "release-reservation", "path": "/internal/v1/inventory/compensate" }
// no explicit input -> the whole forward response is forwarded as `payload`
// explicit input -> each value is a $ref resolved against the saga scope
"input": { "reservationId": { "$ref": "$.steps.reserve-stock.output.data.reservationId" } }
```

Service compensation endpoints accept both shapes (`payload` or `payload.data`),
which keeps them usable by the orchestrator and by a human running curl.

## Non-compensable side effects

Notifications cannot be unsent. The workflow marks that step
`sagaParticipant: false` and `onFailure: CONTINUE, required: false`, and the
notification service exposes a "retract" compensation that only marks the ledger
entry. Pretending an email can be recalled would be a lie in the domain model;
recording the attempt and its retraction is the honest option.

## Recovery

A saga interrupted by a crash is resumed by `RecoveryService`:

| Persisted state at crash | Recovery action |
| --- | --- |
| `STARTED` / `RUNNING` (no live owner) | Drive to `COMPENSATING` and compensate |
| `COMPENSATING` | Resume from the pending participants |
| `COMPENSATION_FAILED` | Retried, bounded by `ORCHESTRATOR_RECOVERY_MAX_ATTEMPTS` |

Recovery of a forward path is deliberately not attempted from an unknown point:
if the forward path cannot be *proven* complete, the safe action is compensation.
Trading a potential false negative (compensating work that would have succeeded)
for never leaving a half-finished transaction is the correct bias.

## Operator runbook

```bash
# Inspect
curl -H "Authorization: Bearer $TOKEN" localhost:18082/api/v1/sagas?status=COMPENSATION_FAILED
curl -H "Authorization: Bearer $TOKEN" localhost:18082/api/v1/sagas/<id>

# Retry only the failed compensations
curl -X POST -H "Authorization: Bearer $TOKEN" \
  localhost:18082/api/v1/sagas/<id>/retry-compensation

# Force a recovery sweep
curl -X POST -H "Authorization: Bearer $TOKEN" \
  localhost:18082/api/v1/operations/recovery/run
```

The saga detail includes every participant (`status`, `compensation_status`,
`compensation_attempt`) and every `compensation_records` row with its payload,
response and error — enough to reconcile by hand if the automated path fails.

## Testing

* `test/engine.test.ts` — successful saga, compensation on failure, compensation
  rejected → `COMPENSATION_FAILED`, retry.
* `tests/integration/stack.integration.test.ts` — saga and step persistence,
  compensation records, recovery discovery.
* Scenario B (`scripts/demo-scenarios.ts`) — end-to-end against running
  services, asserting the reservation is genuinely `RELEASED` in the inventory
  database, not merely reported as compensated.

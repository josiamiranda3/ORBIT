# ADR 003 - Saga compensation instead of distributed transactions

## Context

The order workflow spans three independently owned databases. There is no
atomic transaction across them, and adding one would couple their availability.

## Decision

Implement the saga pattern with orchestration: the orchestrator executes steps,
records each outcome, and drives compensating actions on failure. Compensation is
modelled as a **business action**, not a rollback, and its failure is a
first-class terminal state (COMPENSATION_FAILED).

## Consequences

**Positive**

* Each service keeps its own transaction boundary and its own availability.
* Failure is explicit and inspectable: the saga row plus compensation_records
  tell an operator exactly what happened.
* Compensations are retryable and idempotent.

**Negative**

* There is a window of inconsistency between a step and its compensation. The
  system is eventually consistent, never atomic.
* Compensations can fail permanently and require a human.
* Ids, timestamps and audit rows from the failed attempt remain; the state is not
  byte-for-byte what it was.

## Alternatives considered

* **Two-phase commit / XA.** Couples availability, requires participant support,
  and is operationally hostile. Rejected.
* **Best-effort with no compensation.** Leaves orphaned reservations and charges.
  Exactly what the pattern exists to prevent. Rejected.

## See also

docs/SAGA_PATTERN.md documents the rollback-versus-compensation distinction in
detail.

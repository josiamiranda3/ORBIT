# ADR 004 - Explicit state machines

## Context

Workflows and sagas have eight states each, with specific legal transitions. The
common implementation is scattered if (status === 'X') checks, which drift and
allow illegal states to be persisted.

## Decision

A single transition table per aggregate. ssertTransition(from, to) throws
ConflictError for any edge not in the table. Nothing else assigns status.

## Consequences

**Positive**

* The legal states are readable in one place and testable exhaustively (the unit
  test enumerates the full matrix).
* An illegal transition is a 409 with the allowed targets, not a corrupt row.
* Adding a state forces a deliberate decision about every edge.

**Negative**

* Two files (state-machine.ts for workflows and sagas) that must be updated
  together with the engine.
* Terminal-state handling requires explicit checks (isTerminal, canCancel)
  rather than "anything goes".

## Alternatives considered

* **XState or a similar library.** Adds a dependency and a different mental model
  for what is a small table. Rejected for this scale.
* **Database enum.** PostgreSQL would catch an invalid *value* but not an invalid
  *transition*.

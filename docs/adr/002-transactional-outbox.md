# ADR 002 - Transactional outbox

## Context

Services must both commit a state change and publish an event about it. Two
naive approaches both lose events:

1. Publish inside the transaction - the broker is not transactional with
   PostgreSQL; a rollback after publish leaves a phantom event.
2. Publish after commit - a crash between commit and publish loses the event
   permanently, with no record that it should have been sent.

## Decision

Every critical event is written to an outbox_events table **in the same
transaction** as the state change. A dispatcher claims rows with a lease,
publishes with publisher confirms, and marks them PUBLISHED.

The claim takes a lease (DISPATCHING + locked_until) rather than only
reading the rows, so two dispatchers cannot publish the same event.

## Consequences

**Positive**

* An event exists if and only if its state change committed.
* The broker can be down for hours; events accumulate safely in PostgreSQL and
  publish when it returns.
* Delivery is at-least-once, and the consumer's deduplication makes that safe.

**Negative**

* Additional table, dispatcher loop, and latency between commit and publish
  (bounded by the poll interval, default 1 s).
* Consumers must be idempotent. This is not optional; it is the price.
* Outbox rows need retention management (documented, not automated).

## Alternatives considered

* **Change data capture (Debezium).** The right answer at scale; requires Kafka
  Connect, which is outside the declared stack. Documented as a future path.
* **Two-phase commit.** Fragile, couples availability, and PostgreSQL cannot
  enlist the broker anyway. Rejected.

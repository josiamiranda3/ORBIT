# ADR 008 - At-least-once delivery

## Context

Messaging systems commonly claim "exactly-once". In practice, exactly-once
delivery across a network requires either transactional messaging (not available
here) or idempotent consumers that make the distinction moot.

## Decision

Claim **at-least-once** and make consumers idempotent:

* processed_messages deduplicates by (consumer, messageId).
* Business-level uniqueness indexes make a duplicate attempt fail safely
  (payments(order_id, idempotency_key),
  eservations(order_id) WHERE status='ACTIVE',
  
otifications(order_id, template, channel)).
* Every outbound call carries a deterministic idempotency key.

## Consequences

**Positive**

* The guarantee is honest and matches what the system actually provides.
* Duplicates are handled at the layer that can handle them correctly (the
  business operation), not papered over at the transport.
* The same property makes crash recovery safe.

**Negative**

* Every consumer must be idempotent - a real obligation, carried by the shared
  IdempotencyStore.
* Deduplication storage grows (bounded by a 7-day TTL).

## Alternatives considered

* **Claim exactly-once.** Would be false and would lead reviewers to trust a
  property the system does not provide.

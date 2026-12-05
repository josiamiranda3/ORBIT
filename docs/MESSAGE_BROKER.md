# ORBIT — Message Broker

## Topology

```mermaid
flowchart LR
    subgraph Exchanges
        E1[orbit.events<br/>topic]
        E2[orbit.commands<br/>topic]
        E3[orbit.audit<br/>topic]
        D1[orbit.events.dlx<br/>topic]
        D2[orbit.commands.dlx<br/>topic]
    end
    subgraph Queues
        Q1[orbit.notification.commands]
        Q2[orbit.payment.commands]
        Q3[orbit.inventory.commands]
        Q4[orbit.orchestrator.events]
        Q5[*.dlq]
    end

    E1 -->|"payment.*.v1, inventory.*.v1, workflow.*, saga.*"| Q1
    E2 -->|payment.*.v1| Q2
    E2 -->|inventory.*.v1| Q3
    E1 -->|#| Q4
    Q1 -.->|retry exhausted| D1 --> Q5
    Q2 -.-> D1
    Q3 -.-> D1
```

Every work queue has a dead-letter exchange and a dead-letter queue. Queues are
durable, exchanges are durable, messages are persistent, and publishers wait for
confirms.

**Queue ownership is single.** The consumer declares its own queue arguments
(dead-letter exchange, routing key). Declaring the same queue twice with
different arguments raises `PRECONDITION_FAILED` — a failure mode encountered
during development when the Node side pre-declared queues without the DLX
argument. The fix was to make the Node broker declare only exchanges and DLQs,
never the work queues it does not consume.

## Event contract

Every event is the same envelope, versioned:

```jsonc
{
  "eventId": "uuid",
  "eventType": "PaymentProcessed",
  "eventVersion": 1,
  "occurredAt": "2025-01-01T00:00:00.000Z",
  "correlationId": "corr-...",
  "causationId": "event-id-that-caused-this",
  "producer": "payment-service",
  "payload": { "...": "..." }
}
```

| Field | Purpose |
| --- | --- |
| `eventId` | Deduplication key; stable across redeliveries |
| `eventType` | Routing and validation |
| `eventVersion` | Independent payload evolution |
| `correlationId` | Ties every event of one business flow together |
| `causationId` | The event that caused this one — enables causal chains |
| `producer` | Which service emitted it |
| `payload` | Type-specific body, validated per event type |

**Versioning.** A payload change that is additive is a new optional field in `v1`.
A breaking change ships as `eventVersion: 2` on routing key suffix `.v2`, so
old and new consumers coexist during a rollout.

### Event catalogue

| Event | Producer | Key payload |
| --- | --- | --- |
| `ServiceRegistered` | registry | service, instance |
| `ServiceUnavailable` / `ServiceRecovered` | registry | service, instance, reason |
| `WorkflowStarted` | orchestrator | executionId, workflow, input |
| `WorkflowCompleted` | orchestrator | executionId, result |
| `WorkflowFailed` | orchestrator | executionId, failure, failedStep |
| `WorkflowCancelled` | orchestrator | executionId |
| `SagaStarted` | orchestrator | sagaId, executionId |
| `SagaCompleted` | orchestrator | sagaId |
| `SagaCompensated` | orchestrator | sagaId, compensations |
| `SagaCompensationFailed` | orchestrator | sagaId, compensations |
| `PaymentProcessed` / `PaymentFailed` | payment | paymentId, amountCents, status |
| `InventoryReserved` / `Confirmed` / `Released` | inventory | reservationId, sku, quantity |
| `NotificationCreated` | notification | notificationId, channel, template, status |

Validation rejects an unknown `eventType`, a missing field, or a `status` outside
the published set. An invalid envelope is rejected without requeue: retrying a
payload that violates the contract can never succeed.

## Delivery guarantees

**At least once.** Not exactly once. The reasons:

1. Publisher confirms prove the broker accepted the message, not that the
   consumer processed it.
2. A consumer that crashes after processing but before acking causes redelivery.
3. Acknowledgement and database commit cannot be atomic without a distributed
   transaction — which is what we are avoiding.

The compensating controls make at-least-once safe:

| Control | Implementation |
| --- | --- |
| Consumer idempotency | `processed_messages` unique claim before handling |
| Business idempotency | Unique indexes (`payments(order_id, idempotency_key)`, `notifications(order_id, template, channel)`) |
| Deterministic keys | `exec:<executionId>:<step>` for steps, `saga:<id>:<step>:compensate` for compensation |

A duplicated delivery is therefore observable (a log line, a rejected insert) but
not observable *in the business state*.

## Transactional outbox

Publishing inside a business transaction is not possible: the broker is not
transactional with PostgreSQL. Publishing after the commit loses events if the
process dies in between. The outbox solves both:

```mermaid
sequenceDiagram
    participant S as Service
    participant DB as Its database
    participant D as Dispatcher
    participant MQ as RabbitMQ

    S->>DB: BEGIN
    S->>DB: INSERT payment ...
    S->>DB: INSERT outbox_events ...
    S->>DB: COMMIT
    Note over S,DB: the event exists if and only if the payment exists
    D->>DB: claim batch (status DISPATCHING, lease 30s)
    D->>MQ: publish (publisher confirm)
    D->>DB: status PUBLISHED
```

### Claiming without double publishing

Early in development the claim was `SELECT ... FOR UPDATE SKIP LOCKED` without a
state change. Two dispatchers could both observe `PENDING` after their claim
transactions committed and publish the same event — a real bug, caught by the
integration test `claims outbox batches without double-claiming`.

The claim now takes a lease:

```sql
WITH claimed AS (
  SELECT id FROM outbox_events
   WHERE (status = 'PENDING' AND next_attempt_at <= now())
      OR (status = 'DISPATCHING' AND locked_until < now())   -- crashed dispatcher
   ORDER BY created_at LIMIT $1
   FOR UPDATE SKIP LOCKED
)
UPDATE outbox_events o
   SET status = 'DISPATCHING',
       attempts = o.attempts + 1,
       locked_until = now() + interval '30 seconds'
  FROM claimed WHERE o.id = claimed.id
RETURNING ...;
```

A dispatcher that dies mid-publish leaves a lease that expires, so another
instance retries. The result is at-least-once, which consumers already handle.

## Retry and dead-lettering

```mermaid
flowchart LR
    A[Message delivered] --> B{Handler ok?}
    B -->|yes| C[ack]
    B -->|no| D{retry_count < max?}
    D -->|yes| E[republish via DLX with x-retry-count+1] --> C
    D -->|no| F[nack without requeue] --> G[DLQ]
```

* The retry counter travels in the `x-retry-count` header. It is bounded
  (`RABBITMQ_RETRY_ATTEMPTS`, default 3), so a poison message cannot loop.
* The retried message goes through the dead-letter exchange back to the work
  queue — a durable hop, not an in-memory requeue that a restart would lose.
* Exhaustion nacks without requeue, landing the message in the DLQ where it stays
  inspectable.
* An unparseable message (invalid JSON) is dead-lettered immediately: there is
  nothing to retry.

## Prefetch and backpressure

`prefetch` is set per consumer (default 10). It bounds how much work a consumer
has in flight, which is the cheapest form of backpressure: a slow downstream
slows the consumer instead of unboundedly buffering messages in its process.

## Trace propagation limitation

AMQP has no native W3C context propagation. ORBIT copies `traceparent` into the
message headers on publish and extracts it on consume, then creates a **linked**
consumer span. The message hop is a link, not a parent-child relationship, so a
trace shows the producing span and the consuming span side by side rather than
as a continuous causal chain. Automatic instrumentation covers HTTP only.

This is a property of the transport, not an implementation gap, and is stated
here rather than hidden.

## Idempotent consumer

```python
class IdempotencyStore:
    async def claim(self, consumer, message_id, payload) -> bool:
        # INSERT ... ON CONFLICT DO NOTHING against
        # unique (consumer, message_id); returns False when already present
```

The insert is the concurrency guard: two instances racing on the same message
produce exactly one winner because the database enforces uniqueness. Entries
expire after 7 days — longer than any realistic redelivery window, short enough
that the table stays bounded.

## Operations

| Metric | Meaning |
| --- | --- |
| `rabbitmq_messages_published_total` | Publish attempts by exchange/routing key/outcome |
| `rabbitmq_messages_consumed_total` | Handler outcomes by queue |
| `rabbitmq_redeliveries_total` | Handler failures that triggered a retry |
| `rabbitmq_dead_lettered_total` | Messages that exhausted retries |
| `outbox_pending_events` | Backlog in the outbox |

Inspection:

```bash
# Management UI
open http://localhost:55673      # orbit / <RABBITMQ_PASSWORD>

# Queue depth from the CLI
docker exec orbit-rabbitmq rabbitmqctl list_queues name messages
```

A growing `outbox_pending_events` means the broker or the dispatcher is unhealthy;
the events are safe in PostgreSQL and will publish when the broker returns. A
growing DLQ means a consumer has a bug — the messages are preserved with their
retry headers for inspection.

## Testing

* `tests/integration/broker.integration.test.ts` — publisher confirms, manual
  ack after handler completion, retry-then-DLQ, durable late-consumer recovery,
  unparseable message dead-lettering.
* `packages/core/test/broker.test.ts` — routing key derivation, topology
  declarations, envelope validation, unavailable-connection behaviour.
* Scenario E — duplicate notification suppression end to end.

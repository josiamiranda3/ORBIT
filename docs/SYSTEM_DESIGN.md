# ORBIT — System Design

## Problem statement

A set of independently deployed services must behave like one coherent system:
requests must reach the right instance, failing instances must stop receiving
traffic, multi-service business operations must either complete or be undone, and
operators must be able to see what happened.

ORBIT implements that layer.

## Design principles

| Principle | Concretely |
| --- | --- |
| Explicit state over implicit status | Transition tables, not scattered `if` checks |
| Correctness over convenience | Compensations can fail and that state exists in the schema |
| No hidden coupling | Separate databases, explicit contracts, no shared domain models |
| Fail fast, observe everything | Breakers, bounded retries, structured logs, bounded-cardinality metrics |
| Honest guarantees | At-least-once, not exactly-once; documented degradation modes |
| Closed DSL | Clients send data, never code |

## Core flows

### Flow 1: synchronous request through the gateway

```mermaid
sequenceDiagram
    participant C as Client
    participant G as Gateway
    participant R as Registry
    participant S as Service
    participant DB as Service DB

    C->>G: POST /api/v1/payments
    G->>G: authenticate + authorize
    G->>G: rate limit
    G->>R: discovery (cached)
    G->>S: POST /payments
    S->>DB: INSERT payment + outbox
    DB-->>S: committed
    S-->>G: 201
    G-->>C: 201
```

The synchronous path is only for operations whose result the caller needs
immediately. Everything downstream of a state change is asynchronous.

### Flow 2: multi-service workflow with compensation

```mermaid
sequenceDiagram
    participant O as Orchestrator
    participant I as Inventory
    participant P as Payment
    participant N as Notification

    O->>I: reserve
    I-->>O: ok
    O->>P: charge
    P-->>O: rejected
    O->>I: release (compensation)
    I-->>O: ok
    Note over O,N: notification never called; both steps SKIPPED
```

### Flow 3: event propagation

```mermaid
sequenceDiagram
    participant P as Payment
    participant DB as payment DB
    participant D as Dispatcher
    participant MQ as RabbitMQ
    participant N as Notification
    participant NDB as notification DB

    P->>DB: BEGIN; payment INSERT; outbox INSERT; COMMIT
    D->>DB: claim (lease)
    D->>MQ: publish event
    MQ->>N: consume
    N->>NDB: dedupe claim + notification INSERT
    N->>MQ: ack
```

## Cross-cutting concerns

### Correlation

One identifier flows through everything. A single header set — `x-request-id`,
`x-correlation-id`, `traceparent` — is propagated by the gateway, the orchestrator
and the messaging layer, and recorded in every log line, metric exemplar (via
trace id) and audit row. An operator starts from a failing request id and reaches
the database row, the event, and the service log.

### Idempotency

Three levels, all required:

1. **Transport** — `Idempotency-Key` on gateway mutations; stored response replay.
2. **Message** — `processed_messages` claim per consumed message.
3. **Business** — unique constraints; a repeated operation returns the existing
   result instead of creating a second one.

No level is redundant: the transport protects against client retries, the message
level against broker redelivery, and the business level against everything else
(including an operator running the same curl twice).

### Consistency

| Operation | Consistency |
| --- | --- |
| Read an execution | Strong (single-row read) |
| Advance an execution | Linearizable per execution (CAS on `version_lock`) |
| Register an instance | Linearizable (unique index) |
| Discover instances | Eventually consistent (bounded by cache TTL) |
| Cross-service business state | Eventually consistent (saga) |

The system does not pretend that a cross-service operation is atomic. It makes
each local step atomic and the whole operation recoverable.

## Sizing and scaling

| Component | Stateless? | Scale-out caveat |
| --- | --- | --- |
| Gateway | Yes | None |
| Registry | Yes | Probe locks prevent amplification |
| Orchestrator | Yes | CAS prevents double execution; recovery is per instance |
| Microservices | Yes | Unique `instance_id` per replica |

State is always in PostgreSQL or Redis. No process holds state that another
process needs.

## Technology choices and their rationale

| Choice | Why | Alternative rejected |
| --- | --- | --- |
| Express 5 | Mature, minimal, sufficient for a proxy plus a control plane | Fastify (speed we do not need), NestJS (framework overhead for six endpoints) |
| Zod | One validation vocabulary for HTTP and workflow definitions | Joi (weaker types), manual validation |
| FastAPI | Async, Pydantic v2, generated OpenAPI | Flask (sync), Django (too much for a service) |
| SQLAlchemy 2.0 async / `pg` | Async I/O; explicit SQL | Full ORM (hides the partial indexes and constraints that matter) |
| RabbitMQ | Mature AMQP with DLX and confirms | Kafka (overkill for workflow commands; no per-message ack semantics in the same way) |
| Redis | Rate limits, locks, cache — all ephemeral | PostgreSQL for locks (slower, pollutes the primary) |
| Vitest / Pytest | Fast, native ESM/async | Jest (slower ESM story) |

## Where the complexity actually lives

Ranked by difficulty, which is also where the tests are concentrated:

1. **Saga compensation semantics** — ordering, idempotency, failure states.
2. **Outbox claiming** — concurrency without double-publishing.
3. **Workflow recovery** — resuming from partial state without re-executing
   completed work.
4. **Gateway retry/breaker interaction** — avoiding amplification.
5. **Health state machine** — avoiding flapping and false positives.

Everything else (routing, registry CRUD, service endpoints) is comparatively
simple, and the code reflects that: the engine and saga modules are the largest
and most heavily tested.

## Failure modes and their design responses

| Failure | Design response |
| --- | --- |
| Instance crash | Health probe ejection + gateway cache eviction |
| Service outage | Circuit breaker + stale discovery fallback |
| Broker outage | Transactional outbox |
| Message duplication | Deduplication + business uniqueness |
| Orchestrator crash | Persisted step state + recovery loop |
| Partial workflow | Saga compensation |
| Compensation failure | `COMPENSATION_FAILED` + operator retry |
| Slow dependency | Timeouts at every hop, shorter at each level |
| Traffic spike | Tiered rate limiting + backpressure |
| Redis outage | Local fallback buckets; cache bypass |
| PostgreSQL outage | Readiness reports not-ready; no fabrication |

## Non-goals

* **Not a general-purpose integration platform.** The workflow DSL is deliberately
  closed.
* **Not an event-sourced system.** Events notify; rows are the truth.
* **Not a service mesh.** No sidecars, no mTLS, no traffic-shifting policies.
* **Not multi-tenant.** Isolation between tenants is not modelled.

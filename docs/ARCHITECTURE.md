# ORBIT — Architecture

## 1. Goals and constraints

ORBIT exists to demonstrate, in running code, how a microservice estate is
coordinated. The constraints that shaped every decision:

| Constraint | Consequence |
| --- | --- |
| Backend only | No SPA. The UI surface is Grafana and the REST API. |
| Services must be genuinely independent | Separate processes, separate databases, no shared tables, no shared ORM models. |
| No paid services | Simulated payment/notification providers. |
| Correctness over feature count | Five workflows, not fifty; every one verified. |
| Reproducible | One command to seed, one to run the scenarios, one CI pipeline. |

## 2. Process topology

Seven processes, three languages' worth of concerns split across two runtimes:

| Process | Runtime | Owns | Never does |
| --- | --- | --- | --- |
| `api-gateway` | Node | Routes, identities, clients, API keys, rate limits, idempotency records | Business state |
| `service-registry` | Node | Service catalogue, instances, health checks | Routing decisions |
| `orchestrator` | Node | Workflow definitions, executions, sagas, outbox, audit | Business data of services |
| `payment-service` | Python | Payments, refunds (`orbit_payment`) | Know about inventory |
| `inventory-service` | Python | Stock, reservations (`orbit_inventory`) | Know about payments |
| `notification-service` | Python | Notification ledger (`orbit_notification`) | Know about orders beyond the event payload |
| `postgres`/`redis`/`rabbitmq` | containers | State, coordination, message transport | — |

The gateway, registry and orchestrator share the `@orbit/core` library. That
library contains **no domain logic** — it is configuration, logging, HTTP
envelopes, authentication primitives, resilience primitives and the AMQP client.
Sharing it is a deliberate tradeoff: three copies of the circuit breaker would
drift.

## 3. Control plane vs data plane

```mermaid
flowchart LR
    subgraph Control["Control plane (changes rarely, read constantly)"]
        R[Registry: instances + health]
        RT[Gateway: routes]
        W[Orchestrator: definitions]
    end
    subgraph Data["Data plane (per request)"]
        P[Proxy: resolve -> pick -> call]
        S[Step executor: DAG layers]
    end
    Control -->|cached with TTL + stale fallback| Data
```

The data plane never writes control-plane state. When the registry is
unreachable, the gateway serves the last known instance set for
`GATEWAY_DISCOVERY_STALE_MS` and logs the degradation; it does not stop serving
traffic, and it does not invent instances.

## 4. Request lifecycle through the gateway

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant G as Gateway
    participant DB as PostgreSQL
    participant R as Registry
    participant S as Microservice

    C->>G: POST /api/v1/payments (JWT)
    G->>G: request id, correlation id, traceparent
    G->>DB: load principal (user / API key)
    G->>G: RBAC check
    G->>DB: idempotency claim (if Idempotency-Key)
    G->>G: token bucket (global + client + route)
    G->>G: match route (full path)
    G->>R: discovery /payment-service (cached)
    G->>G: load balance + circuit breaker
    G->>S: forward (stripped credentials, added context)
    S-->>G: 201
    G->>DB: store idempotent response
    G-->>C: 201 + x-orbit-* headers
```

Failure branches, in the order they are checked:

1. No credential → `401 AUTH_REQUIRED`.
2. Role lacks permission → `403 FORBIDDEN`.
3. Rate limit → `429 RATE_LIMITED` with `Retry-After`.
4. Idempotency replay → stored response, `idempotent-replay: true`.
5. No route → `404 ROUTE_NOT_FOUND`.
6. No healthy instance → `502 UPSTREAM_UNAVAILABLE`.
7. Circuit open → `503 CIRCUIT_OPEN` (no network call).
8. Upstream timeout → `504 UPSTREAM_TIMEOUT`.
9. Upstream 5xx → retried through the route policy, then `502`.

## 5. Orchestration model

Workflows are declarative JSON. A definition is validated against a Zod schema,
then against the dependency graph (Kahn's algorithm; a cycle is reported with
the nodes involved), then pinned to the execution by checksum. A running
execution keeps using the definition it started with, even if a newer version is
registered.

```mermaid
stateDiagram-v2
    [*] --> CREATED
    CREATED --> PENDING
    PENDING --> RUNNING
    RUNNING --> WAITING
    WAITING --> RUNNING
    RUNNING --> COMPENSATING
    WAITING --> COMPENSATING
    COMPENSATING --> FAILED
    RUNNING --> COMPLETED
    RUNNING --> FAILED
    PENDING --> CANCELLED
    RUNNING --> CANCELLED
    COMPLETED --> [*]
    FAILED --> [*]
    CANCELLED --> [*]
```

The transition table lives in `packages/orchestrator/src/state-machine.ts` and is
the only path to a status change: `assertTransition` throws
`INVALID_STATE_TRANSITION` otherwise. The unit tests enumerate the full matrix
(see `packages/orchestrator/test/domain.test.ts`).

### Step execution

Steps run layer by layer. The layers come from the dependency graph, so
independent steps in the same layer run concurrently, bounded by
`concurrency` (definition) and `ORCHESTRATOR_MAX_CONCURRENCY` (process).
Within a layer, a failing step stops the layer's remaining work, marks the
unreached steps `SKIPPED`, and hands control to the failure policy:

| `onFailure` | Behaviour |
| --- | --- |
| `FAIL` | Stop, no compensation |
| `SKIP_REMAINING` | Stop, no compensation, remaining steps skipped |
| `CONTINUE` | Only for `required: false`; continue with the next layer |
| `COMPENSATE` | Start the saga compensation path |

## 6. Data ownership

```mermaid
erDiagram
    ORBIT_DB ||--o{ workflow_definitions : contains
    ORBIT_DB ||--o{ workflow_executions : contains
    ORBIT_DB ||--o{ saga_executions : contains
    ORBIT_DB ||--o{ outbox_events : contains
    ORBIT_DB ||--o{ routes : contains
    ORBIT_DB ||--o{ service_instances : contains
    PAYMENT_DB ||--o{ payments : owns
    PAYMENT_DB ||--o{ refunds : owns
    INVENTORY_DB ||--o{ stock : owns
    INVENTORY_DB ||--o{ reservations : owns
    NOTIFICATION_DB ||--o{ notifications : owns
```

Each service's database also has its own `outbox_events` and
`processed_messages`. That duplication is intentional: the outbox is part of the
service's transactional boundary, so it must live in the same database as the
state change it accompanies.

There are **no cross-database foreign keys**. A payment references an order id as
data, not as a constraint. Referential integrity across services is the
orchestrator's job, which is precisely why sagas exist.

## 7. Consistency model

| Concern | Guarantee | Mechanism |
| --- | --- | --- |
| Workflow state | Linearizable per execution | `version_lock` compare-and-swap on every update |
| Saga state | Linearizable per saga | same CAS pattern |
| Payment/refund | Exactly one payment per (order, idempotency key) | unique partial index |
| Reservation | At most one ACTIVE reservation per order | unique partial index |
| Notification | At most one notification per (order, template, channel) | unique index |
| Event delivery | At least once | outbox + publisher confirms |
| Event processing | Effectively once | `processed_messages` claim before handling |

No component claims exactly-once delivery. The compensating control — idempotent
consumers and idempotent business operations — is what makes at-least-once safe.

## 8. Failure domains

```mermaid
flowchart TB
    subgraph Isolated["Isolated failures"]
        A[One inventory instance dies] -->|health probe| B[Registry marks UNHEALTHY] --> C[Gateway stops routing to it]
        D[Payment service down] -->|breaker opens| E[Fast 503, no cascade]
        F[RabbitMQ down] -->|outbox retains events| G[State stays correct, events retry]
        H[Redis down] -->|local fallback bucket| I[Rate limiting degrades, not stops]
    end
    subgraph NotIsolated["Not isolated (documented)"]
        J[PostgreSQL down] --> K[Registry + orchestrator not ready]
        L[Registry down] --> M[Discovery serves stale set until TTL]
    end
```

The two deliberately *not* isolated dependencies are PostgreSQL (source of
truth) and the registry (the only authority on instance health). For the
registry, the gateway mitigates with a stale cache; for PostgreSQL, readiness
correctly reports `NOT_READY`, because the platform genuinely cannot serve.

## 9. Extension points

* **New service**: implement the internal contract (`/health`, `/ready`,
  optional `/internal/v1/<name>/compensate`), point `DATABASE_URL` at its own
  database, use `RegistryClient` from `orbit_shared`. No gateway change is
  needed if the route is registered dynamically.
* **New step type**: extend `STEP_TYPES` in `workflow-definition.ts` and handle
  it in `engine.runStep`. The validator will accept it automatically.
* **New load-balancing strategy**: implement `LoadBalancer.pick` and add the
  name to `LOAD_BALANCERS`; both the gateway and the registry use the same
  implementation.

## 10. What this architecture deliberately is not

* **Not a service mesh.** No sidecar, no mTLS, no L7 policy engine. Routing and
  resilience are in-process.
* **Not an event-sourcing system.** Events are notifications; state lives in
  relational rows.
* **Not a general workflow engine.** The DSL is closed: steps call HTTP
  operations, conditions use a fixed predicate grammar, nothing is executable
  code from the client.

# ORBIT — Mermaid Diagrams

All diagrams in one place. They are also embedded in the component documents.

## 1. High-level architecture

```mermaid
flowchart TB
    Client([API client]) -->|JWT / API key| GW[API Gateway :8080]
    GW -->|routes| DB0[(orbit)]
    GW -->|discovery| REG[Service Registry :8081]
    GW -->|proxy| PAY[Payment :8091]
    GW -->|proxy| INV[Inventory :8092]
    GW -->|proxy| NOT[Notification :8093]

    ORC[Orchestrator :8082] -->|discovery| REG
    ORC -->|steps| PAY
    ORC -->|steps| INV
    ORC -->|steps| NOT
    ORC --> DB0

    REG --> DB0
    PAY --> PG1[(orbit_payment)]
    INV --> PG2[(orbit_inventory)]
    NOT --> PG3[(orbit_notification)]

    PAY --> MQ{{RabbitMQ}}
    INV --> MQ
    NOT --> MQ
    ORC --> MQ

    GW --> REDIS[(Redis)]
    REG --> REDIS
    ORC --> REDIS

    GW -.-> PROM[Prometheus]
    ORC -.-> PROM
    PAY -.-> PROM
    PROM --> GRAF[Grafana]
```

## 2. API Gateway request flow

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant G as Gateway
    participant DB as PostgreSQL
    participant R as Registry
    participant S as Service

    C->>G: request
    G->>G: request/correlation/trace ids
    G->>DB: resolve principal
    G->>G: RBAC
    G->>DB: idempotency claim
    G->>G: rate limit (global + client + route)
    G->>G: match route
    G->>R: discovery (cached)
    G->>G: load balance + breaker
    G->>S: forward (no caller credentials)
    S-->>G: response
    G->>DB: store idempotent response
    G-->>C: response + x-orbit-* headers
```

## 3. Service registration

```mermaid
sequenceDiagram
    participant S as Service
    participant R as Registry
    participant DB as PostgreSQL

    S->>R: POST /registry/services (HMAC)
    R->>DB: upsert services
    R->>DB: upsert instance (ACTIVE, UNKNOWN, expires_at)
    R-->>S: 201
    loop heartbeat interval
        S->>R: POST /registry/services/{name}/heartbeat
        R->>DB: extend expires_at
    end
    R->>DB: janitor marks expired instances
```

## 4. Service discovery

```mermaid
sequenceDiagram
    participant G as Gateway
    participant C as Cache
    participant R as Registry

    G->>C: lookup
    alt cache hit
        C-->>G: instances
    else miss
        G->>R: GET /discovery/{name}
        alt registry available
            R-->>G: routable instances
            G->>C: store (TTL)
        else registry down
            G->>C: stale entry (< stale TTL)
            Note over G: degraded, logged
        end
    end
```

## 5. RabbitMQ event flow

```mermaid
flowchart LR
    subgraph Producers
        P[Payment]
        I[Inventory]
        N[Notification]
        O[Orchestrator]
    end
    P --> E[orbit.events topic]
    I --> E
    N --> E
    O --> E
    E -->|workflow.*, saga.*, payment.*, inventory.*| QN[notification.commands]
    E -->|#| QO[orchestrator.events]
    QN -->|handler fails x3| DLX[orbit.events.dlx]
    DLX --> DLQ[notification.commands.dlq]
    N -->|outbox| E
```

## 6. Saga orchestration

```mermaid
sequenceDiagram
    participant O as Orchestrator
    participant I as Inventory
    participant P as Payment
    participant DB as orbit

    O->>DB: execution RUNNING, saga STARTED
    O->>I: reserve
    I-->>O: reservationId
    O->>DB: step COMPLETED
    O->>P: charge
    P-->>O: REJECTED
    O->>DB: saga COMPENSATING
    O->>I: release(reservationId)
    I-->>O: RELEASED
    O->>DB: compensation SUCCEEDED, saga COMPENSATED
```

## 7. Compensation flow

```mermaid
flowchart TB
    A[Step failed] --> B[Saga COMPENSATING]
    B --> C{More completed participants?}
    C -->|yes| D[Next participant, reverse order]
    D --> E[Invoke compensation idempotently]
    E --> F{Success?}
    F -->|yes| G[Record compensation SUCCEEDED] --> C
    F -->|no| H{Retries left?}
    H -->|yes| I[Backoff] --> E
    H -->|no| J[Record FAILED]
    J --> K[Saga COMPENSATION_FAILED]
    K --> L[Operator retry endpoint]
    C -->|no| M[Saga COMPENSATED]
```

## 8. Circuit breaker lifecycle

```mermaid
stateDiagram-v2
    [*] --> CLOSED
    CLOSED --> CLOSED: success (reset window)
    CLOSED --> CLOSED: failure below threshold
    CLOSED --> OPEN: failures >= threshold in window
    OPEN --> OPEN: call rejected (no network)
    OPEN --> HALF_OPEN: recovery timeout elapsed
    HALF_OPEN --> CLOSED: successThreshold successes
    HALF_OPEN --> OPEN: probe fails
    HALF_OPEN --> HALF_OPEN: probe in flight
```

## 9. Database architecture

```mermaid
erDiagram
    ORBIT ||--o{ services : ""
    ORBIT ||--o{ service_instances : ""
    ORBIT ||--o{ workflow_definitions : ""
    ORBIT ||--o{ workflow_executions : ""
    ORBIT ||--o{ saga_executions : ""
    ORBIT ||--o{ outbox_events : ""
    ORBIT ||--o{ audit_logs : ""
    ORBIT_PAYMENT ||--o{ payments : ""
    ORBIT_PAYMENT ||--o{ refunds : ""
    ORBIT_INVENTORY ||--o{ stock : ""
    ORBIT_INVENTORY ||--o{ reservations : ""
    ORBIT_NOTIFICATION ||--o{ notifications : ""

    services {
        uuid id PK
        text name UK
    }
    service_instances {
        uuid id PK
        text service_name FK
        text instance_id
        text health_status
        timestamptz expires_at
    }
    workflow_executions {
        uuid id PK
        text status
        int version_lock
    }
    saga_executions {
        uuid id PK
        text status
        text compensation_status
    }
    payments {
        uuid id PK
        text order_id
        text idempotency_key
        text status
    }
    reservations {
        uuid id PK
        text order_id
        text status
    }
    notifications {
        uuid id PK
        text order_id
        text template
        text channel
    }
```

## 10. Deployment architecture

```mermaid
flowchart TB
    subgraph host["Docker host"]
        subgraph net["orbit-net"]
            PG[(postgres:16)]
            RD[(redis:7)]
            MQ[(rabbitmq:4)]
            PR[prometheus]
            GF[grafana]
        end
        subgraph app["Application processes"]
            GW[api-gateway]
            RG[service-registry]
            OC[orchestrator]
            S1[payment]
            S2[inventory]
            S3[notification]
        end
    end
    user([operator]) -->|:18080| GW
    user -->|:13000| GF
    GF --> PR
    PR -. scrape .-> GW
    PR -. scrape .-> OC
    PR -. scrape .-> S1
```

## 11. Workflow state machine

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

## 12. Transactional outbox

```mermaid
sequenceDiagram
    participant S as Service
    participant DB as Its database
    participant D as Dispatcher
    participant MQ as RabbitMQ

    S->>DB: BEGIN
    S->>DB: business INSERT
    S->>DB: outbox INSERT
    S->>DB: COMMIT
    D->>DB: claim (DISPATCHING, lease)
    D->>MQ: publish (confirm)
    D->>DB: PUBLISHED
    Note over D,DB: crash after publish -> lease expires -> republish
```

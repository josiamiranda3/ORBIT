# ORBIT — Database Design

## Ownership model

| Database | Owner | Contents |
| --- | --- | --- |
| `orbit` | Gateway, Registry, Orchestrator | Control plane, execution state, audit |
| `orbit_payment` | Payment service | `payments`, `payment_items`, `refunds` (+ outbox, dedup) |
| `orbit_inventory` | Inventory service | `stock`, `reservations`, `reservation_items` (+ outbox, dedup) |
| `orbit_notification` | Notification service | `notifications` (+ outbox, dedup) |

The three Node processes share `orbit` because they are the platform's control
plane, not separate business domains. Each microservice has its **own database**.
No service credentials are granted to another service's database, and no
cross-database foreign key exists.

Each service database also contains its own `outbox_events` and
`processed_messages`. That is intentional: the outbox must commit atomically with
the business state it accompanies, so it lives in the same database.

## Schema — platform (`orbit`)

```mermaid
erDiagram
    services ||--o{ service_instances : has
    service_instances ||--o{ service_health_checks : records
    workflow_definitions ||--o{ workflow_executions : instantiates
    workflow_executions ||--o{ workflow_steps : contains
    workflow_executions ||--o{ saga_executions : owns
    saga_executions ||--o{ saga_steps : contains
    saga_steps ||--o{ compensation_records : compensates
    clients ||--o{ api_keys : issues
    users ||--o{ refresh_tokens : holds

    workflow_definitions {
        uuid id PK
        text name
        int version
        jsonb definition
        text checksum
    }
    workflow_executions {
        uuid id PK
        text status
        jsonb input
        jsonb context
        jsonb failure
        text idempotency_key
        int version_lock
    }
    saga_executions {
        uuid id PK
        text status
        text compensation_status
        text failed_step
        int recovery_attempts
        int version_lock
    }
    outbox_events {
        uuid id PK
        uuid event_id UK
        text status
        timestamptz locked_until
        int attempts
    }
    audit_logs {
        bigserial id PK
        text action
        text resource_type
        text outcome
    }
```

### Design rules applied

| Rule | Where |
| --- | --- |
| UUID primary keys | Every table (opaque ids, no enumeration, safe to expose) |
| Foreign keys with explicit delete behaviour | `ON DELETE CASCADE` for owned children, `RESTRICT` for referenced definitions |
| Unique constraints as correctness guards | `(service_name, instance_id)`, `(name, version)`, `event_id`, `(consumer, message_id)`, `(scope, idempotency_key)` |
| Check constraints for enums | Every `status` column, port ranges, positive quantities |
| Partial unique indexes | `workflow_executions(idempotency_key) WHERE NOT NULL`, `reservations(order_id) WHERE status='ACTIVE'` |
| JSONB for open payloads | Workflow definitions, execution context, event payloads |
| Separate columns for queried data | Never query into JSONB for filtering that matters |
| `version_lock` for optimistic concurrency | `workflow_executions`, `saga_executions` |

### Why partial unique indexes matter

```sql
-- At most one ACTIVE reservation per order, but any number of historical ones.
CREATE UNIQUE INDEX reservations_active_order_key
    ON reservations (order_id) WHERE status = 'ACTIVE';
```

This is a correctness guarantee enforced by the database, not by application
logic that could race. Two concurrent reservation requests for the same order
produce one success and one `23505`, which the service maps to a conflict.

## Schema — payment (`orbit_payment`)

```sql
CREATE TABLE payments (
    id UUID PRIMARY KEY,
    order_id TEXT NOT NULL,
    amount_cents BIGINT NOT NULL CHECK (amount_cents > 0),
    currency CHAR(3) NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('CONFIRMED','REJECTED','REFUNDED')),
    idempotency_key TEXT,
    failure_code TEXT,
    correlation_id TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX payments_order_idempotency_key
    ON payments (order_id, idempotency_key) WHERE idempotency_key IS NOT NULL;

CREATE TABLE refunds (
    id UUID PRIMARY KEY,
    payment_id UUID NOT NULL REFERENCES payments (id) ON DELETE CASCADE,
    amount_cents BIGINT NOT NULL CHECK (amount_cents > 0),
    status TEXT NOT NULL CHECK (status IN ('SUCCEEDED','FAILED')),
    ...
);
CREATE UNIQUE INDEX refunds_payment_key ON refunds (payment_id);  -- compensation is idempotent
```

## Schema — inventory (`orbit_inventory`)

```sql
CREATE TABLE stock (
    sku TEXT PRIMARY KEY,
    available_quantity INTEGER NOT NULL CHECK (available_quantity >= 0),
    reserved_quantity INTEGER NOT NULL CHECK (reserved_quantity >= 0),
    ...
);
```

The `CHECK (>= 0)` constraints are the last line of defence: if application logic
has a bug under concurrency, the database refuses to produce negative stock
rather than silently corrupting the ledger.

## Schema — notification (`orbit_notification`)

```sql
CREATE UNIQUE INDEX notifications_dedupe_key
    ON notifications (order_id, template, channel);
```

This is what makes at-least-once event delivery safe: a redelivered
`WorkflowCompleted` event cannot produce a second email.

## Migrations

Plain SQL files, applied in lexical order, recorded with a checksum:

```
packages/service-registry/migrations/001_registry.sql
packages/api-gateway/migrations/001_gateway.sql
packages/orchestrator/migrations/001_orchestrator.sql
services/*/migrations/001_*.sql
services/shared/migrations/002_outbox_lease.sql
```

| Property | Behaviour |
| --- | --- |
| Applied once | `schema_migrations` records id + checksum + duration |
| Immutable | Editing an applied file is a hard error, not a silent divergence |
| Transactional | Each file runs in one transaction |
| Concurrency-safe | A PostgreSQL advisory lock serialises concurrent runners |
| Idempotent guards | `IF NOT EXISTS` / `IF EXISTS` where a re-run is harmless |

The advisory lock was added after two processes starting simultaneously produced
`duplicate key value violates unique constraint "pg_type_typname_nsp_index"` —
concurrent `CREATE TABLE IF NOT EXISTS` is not atomic in the catalog.

The Python runner supports `$$ ... $$` dollar-quoted blocks and quoted strings
when splitting statements, because a naive `split(';')` breaks on them.

## Transactions

| Operation | Isolation | Why |
| --- | --- | --- |
| Registration upsert | READ COMMITTED | Uniqueness is enforced by the index |
| Health update + history insert | READ COMMITTED | Both writes must land together |
| Workflow status change | READ COMMITTED + CAS | `version_lock` prevents lost updates |
| Reservation | READ COMMITTED + `SELECT ... FOR UPDATE` | Row locks taken in SKU order to avoid deadlocks |
| Outbox claim | READ COMMITTED + `SKIP LOCKED` + lease | Concurrent dispatchers must not double-publish |

No transaction spans two databases. That constraint is the reason the saga
pattern exists.

## Indexing

Indexes exist for the queries the code actually runs:

| Index | Query it serves |
| --- | --- |
| `service_instances_discovery_idx (service_name, health_status, status, expires_at)` | Discovery |
| `service_instances_expiry_idx ... WHERE status = 'ACTIVE'` | Expiry janitor |
| `workflow_executions_recovery_idx ... WHERE status IN (...)` | Recovery scan |
| `workflow_executions_status_idx (status, created_at DESC)` | Execution listing |
| `outbox_events_dispatch_idx ... WHERE status IN ('PENDING','DISPATCHING')` | Dispatcher claim |
| `processed_messages(consumer, message_id)` unique | Deduplication |
| `audit_logs_created_at_idx` | Audit listing |

Partial indexes keep the hot paths small: the recovery index only contains
non-terminal executions, which is a tiny fraction of the table.

## Retention

| Table | Growth | Strategy |
| --- | --- | --- |
| `service_health_checks` | One row per instance per sweep | Pruned by the registry janitor (24 h) |
| `processed_messages` | One row per consumed message | `expires_at` + purge (7 days) |
| `outbox_events` | One row per event | Published rows kept for audit; a purge job is documented, not automated |
| `audit_logs` | Append-only | Retention is an operational policy; see `docs/IMPLEMENTATION_STATUS.md` |

Retention is called out where it is manual, rather than assumed.

## Backup and recovery

Not implemented in this repository (it is infrastructure, not application code),
but the requirements are:

* PostgreSQL: point-in-time recovery via WAL archiving; the platform must be
  restored consistently with RabbitMQ (the outbox makes event loss recoverable).
* Redis: no persistence requirement — it holds only derived state (rate limits,
  locks, discovery cache). Loss degrades rate limiting briefly, never data.

## Testing

* `tests/integration/stack.integration.test.ts` — registry queries, expiry, CAS
  races, outbox leasing, saga persistence.
* `tests/integration/repositories.integration.test.ts` — route CRUD, identity,
  idempotency lifecycle, audit, filtered listing.
* `packages/orchestrator/test/engine.test.ts` — repository contract through a
  stateful fake that mirrors the CAS semantics.

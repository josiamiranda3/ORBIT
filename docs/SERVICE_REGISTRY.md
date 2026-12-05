# ORBIT — Service Registry and Discovery

## Responsibilities

The registry is the **only** authority on which service instances exist and which
are healthy. The gateway and the orchestrator consume its decisions; neither
probes instances on its own. Centralising this avoids the classic failure where
three components disagree about whether an instance is alive.

## Domain model

```mermaid
erDiagram
    services ||--o{ service_instances : has
    service_instances ||--o{ service_health_checks : records
    services {
        uuid id PK
        text name UK
    }
    service_instances {
        uuid id PK
        text service_name FK
        text instance_id
        text host
        int port
        text protocol
        text version
        int weight
        text health_status
        int consecutive_failures
        int consecutive_successes
        timestamptz last_heartbeat_at
        timestamptz expires_at
        text status
        jsonb metadata
    }
```

`(service_name, instance_id)` is unique: re-registering the same instance
refreshes the row instead of creating a duplicate. That is what makes service
startup idempotent and restart-safe.

## Registration and heartbeat

```mermaid
sequenceDiagram
    participant S as Microservice
    participant R as Registry
    participant DB as PostgreSQL

    S->>R: POST /api/v1/registry/services (HMAC signed)
    R->>DB: upsert services
    R->>DB: upsert service_instances (status ACTIVE, expires_at = now + ttl)
    R-->>S: 201 (health_status = UNKNOWN)
    loop every REGISTRY_HEARTBEAT_SECONDS
        S->>R: POST .../heartbeat?instanceId=...
        R->>DB: refresh last_heartbeat_at, expires_at
    end
    Note over R,DB: janitor marks instances whose expires_at passed as EXPIRED
```

**A heartbeat is not a health signal.** It proves the process is alive and wants
traffic; only the prober can mark an instance `HEALTHY`. An instance that
registers and never passes a probe stays `UNKNOWN` and is never routed to. This
separation is the direct implementation of the requirement "do not treat an
instance as healthy just because its registration exists".

If a heartbeat finds the registration gone (TTL expiry, registry restart), the
client re-registers automatically instead of disappearing from discovery.

## Health state machine

```mermaid
stateDiagram-v2
    [*] --> UNKNOWN
    UNKNOWN --> DEGRADED: 1 failed probe
    UNKNOWN --> DEGRADED: 1 successful probe
    DEGRADED --> UNHEALTHY: 3 consecutive failures
    DEGRADED --> HEALTHY: 2 consecutive successes
    HEALTHY --> DEGRADED: 1 failed probe
    UNHEALTHY --> HEALTHY: 2 consecutive successes
    UNHEALTHY --> UNHEALTHY: failures continue
```

Rationale:

* **One failure is not an outage.** A single slow probe should not remove a
  healthy instance from rotation, so the first failure downgrades to `DEGRADED`
  (still routable) rather than `UNHEALTHY`.
* **Recovery needs two successes.** A flapping instance must not oscillate
  between routable and not routable on every probe.
* **Three failures to eject.** At a 10-second probe interval, that is ~30
  seconds of continuous failure before ejection — deliberate hysteresis.

These thresholds live in `HEALTH_THRESHOLDS` (`packages/service-registry/src/domain.ts`)
and are logged with every transition.

### Probe execution

* Concurrency is bounded (`REGISTRY_PROBE_CONCURRENCY`, default 8) so a fleet of
  slow instances cannot exhaust sockets.
* Each probe has a hard timeout (`REGISTRY_PROBE_TIMEOUT_MS`, default 2 s).
* When several registry instances run, a short Redis lock per target ensures one
  probe per instance per sweep; contenders skip and increment `skipped`.
  Without this, three registries would apply three failures per interval and
  eject instances three times faster than intended.
* The sweep also expires instances whose TTL elapsed, and prunes health-check
  rows older than the retention window.

## Discovery

`GET /api/v1/discovery/{service_name}` returns the routable set plus a selected
instance:

```jsonc
{
  "data": {
    "service": "inventory-service",
    "strategy": "WEIGHTED_ROUND_ROBIN",
    "instances": [ { "instanceId": "local-1", "healthStatus": "HEALTHY", "weight": 2, "...": "..." } ],
    "selected": { "id": "...", "instanceId": "local-1", "...": "..." }
  }
}
```

Routable means, simultaneously:

1. `status = 'ACTIVE'` (not `EXPIRED`, not `DEREGISTERED`),
2. `expires_at > now()`,
3. `health_status IN ('HEALTHY','DEGRADED')`.

The gateway re-applies the same predicate to cached data, so a cached entry that
expired while cached is never used.

### Cache strategy

Redis, per `(service, version, protocol, limit)` key, TTL
`REGISTRY_DISCOVERY_CACHE_TTL_SECONDS` (default 5 s).

* **Invalidation:** every write (register, heartbeat, deregister, health change)
  deletes the affected keys, so a change is visible immediately; the TTL is only
  a backstop for a lost invalidation.
* **Defence in depth:** a cached payload is filtered again on read against
  `expires_at` and routability, so a stale cache entry cannot resurrect a dead
  instance.
* **Failure mode:** a Redis outage disables the cache (reads fall through to
  PostgreSQL), it does not fail discovery.

## API

| Method | Path | Purpose |
| --- | --- | --- |
| `POST` | `/api/v1/registry/services` | Register (idempotent upsert) |
| `GET` | `/api/v1/registry/services` | List, with `search`, `healthStatus`, `instanceStatus`, `includeInstances`, pagination |
| `GET` | `/api/v1/registry/services/{serviceName}` | One service with its instances |
| `PATCH` | `/api/v1/registry/services/{serviceName}/instances/{instanceId}` | Update weight, version, metadata, TTL |
| `DELETE` | `/api/v1/registry/services/{serviceName}` | Deregister one instance (`?instanceId=`) or all |
| `POST` | `/api/v1/registry/services/{serviceName}/heartbeat` | Refresh TTL |
| `GET` | `/api/v1/discovery/{serviceName}` | Routable instances + selection |
| `GET` | `/api/v1/registry/health` | Aggregate counts |
| `POST` | `/api/v1/registry/health/probe` | Trigger a manual sweep |

Writes require a verified identity (`X-Service-Auth` HMAC). External callers
cannot register or deregister services by sending a header.

## Concurrency and consistency

* Registration is an upsert inside a transaction; the unique index on
  `(service_name, instance_id)` is the final guard against duplicates under a
  race.
* Health updates use a transaction that writes both the instance row and the
  `service_health_checks` history row, so the history can never disagree with the
  current status.
* Expiry is a single `UPDATE ... RETURNING` statement, so two registry instances
  cannot both "win" and double-count an expiry.

## Operations

* **Metrics:** `service_health_status`, `service_instances_registered`,
  `orbit_http_requests_total`, probe latency in the structured logs.
* **Tuning:** `REGISTRY_HEALTH_INTERVAL_MS` (sweep period),
  `REGISTRY_INSTANCE_TTL_SECONDS` (registration TTL),
  `REGISTRY_PROBE_TIMEOUT_MS`, `REGISTRY_PROBE_CONCURRENCY`.
  TTL should be at least 3× the heartbeat interval, otherwise healthy services
  expire between heartbeats.
* **Scaling:** the registry is stateless apart from its database and the probe
  locks, so instances can be added freely; the lock prevents probe amplification.

## Testing

* `test/registry.test.ts` — domain rules: routability, health transitions,
  payload validation.
* `test/service.test.ts` — service layer with a fake repository: cache
  invalidation, TTL defaults, not-found paths, prober sweeps, timeouts,
  concurrent-sweep guard.
* `test/routes.test.ts` — HTTP contract, including rejection of unauthenticated
  writes.
* `tests/integration/stack.integration.test.ts` — real PostgreSQL: duplicate
  prevention, expiry, health history, real HTTP probes.
* `tests/integration/repositories.integration.test.ts` — search/filter queries,
  metadata updates, discovery by version.

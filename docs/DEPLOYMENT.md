# ORBIT — Deployment

## Deployment shapes

| Shape | Use | Compose files |
| --- | --- | --- |
| Development | Iterate on the host, infrastructure in containers | `docker-compose.yml` |
| Full stack | Everything in containers, reproducible | `docker-compose.yml` + `docker-compose.services.yml` |
| Production-oriented | Same images, external managed services | `docker-compose.services.yml` with overrides |

## Images

| Image | Base | Size strategy |
| --- | --- | --- |
| `orbit/node-service` | `node:22-alpine` | Multi-stage: build with dev deps, run with production deps only |
| `orbit/python-service` | `python:3.12-slim` | Multi-stage: wheels built in a builder, runtime has no compilers |

Both images:

* run as a **non-root** user (`orbit`, uid 10001),
* declare a `HEALTHCHECK` against `/health`,
* use `tini`/`dumb-init` semantics for correct signal forwarding so
  `docker stop` triggers the graceful shutdown path,
* set `NODE_ENV=production` / `PYTHONUNBUFFERED=1`.

## Compose topology

```mermaid
flowchart TB
    subgraph net["orbit-net (bridge)"]
        PG[(postgres)]
        RD[(redis)]
        MQ[(rabbitmq)]
        PR[prometheus]
        GF[grafana]
        GW[api-gateway]
        RG[service-registry]
        OC[orchestrator]
        PY1[payment]
        PY2[inventory]
        PY3[notification]
    end
    internet([internet]) -->|8080| GW
    GW --> RG
    GW --> PY1
    GW --> PY3
    OC --> RG
    OC --> PY1
    OC --> PY2
    OC --> PY3
    RG --> PG
    GW --> PG
    OC --> PG
    PY1 --> PG
    PY2 --> PG
    PY3 --> PG
    GW --> RD
    RG --> RD
    OC --> RD
    PY1 --> MQ
    PY2 --> MQ
    PY3 --> MQ
    OC --> MQ
    PR -.->|scrape| GW
    PR -.->|scrape| OC
    GF --> PR
```

## Start-up ordering

Compose dependencies express intent, but the services are written to tolerate
disorder:

| Service | Depends on | If the dependency is late |
| --- | --- | --- |
| PostgreSQL, Redis, RabbitMQ | — | — |
| Gateway, Registry, Orchestrator | postgres (healthy) | Retries migrations under an advisory lock; fails fast on unreachable DB |
| Microservices | postgres, rabbitmq (healthy) | Migration runner retries; registry registration retries; the service still serves |
| Prometheus, Grafana | — | Scrape targets appear when services start |

`depends_on: condition: service_healthy` is used for the databases so the common
case is clean; the retry logic covers the rest.

## Configuration

All configuration comes from the environment. A container that starts with an
invalid configuration exits immediately with a message naming the variable —
never halfway through the first request.

Required in production:

| Variable | Notes |
| --- | --- |
| `JWT_SECRET` | ≥ 32 random bytes; rotate on a schedule |
| `SERVICE_AUTH_SECRET` | ≥ 32 random bytes; shared by all internal callers |
| `ORBIT_DATABASE_URL` | Platform database |
| `*_DATABASE_URL` | One per microservice |
| `REDIS_URL`, `RABBITMQ_URL` | Infrastructure |
| `REGISTRY_URL`, `ORCHESTRATOR_URL` | Service topology |

## Health checks and readiness

| Probe | Endpoint | Meaning | Kubernetes mapping |
| --- | --- | --- | --- |
| Liveness | `/health` | Process responsive | `livenessProbe` |
| Readiness | `/ready` | Dependencies satisfied | `readinessProbe` |
| Metrics | `/metrics` | Prometheus scrape | ServiceMonitor |

Liveness never touches a dependency. A restart because PostgreSQL had a blip
would turn a 5-second database issue into a 60-second outage.

Readiness aggregates dependencies with individual timeouts and criticality:

```jsonc
{
  "ready": true,
  "status": "DEGRADED",
  "dependencies": {
    "postgresql": { "status": "UP", "critical": true, "latencyMs": 2 },
    "redis": { "status": "DOWN", "critical": false, "latencyMs": 5 }
  }
}
```

## Graceful shutdown

```mermaid
sequenceDiagram
    participant D as Docker/K8s
    participant P as Process
    participant C as In-flight requests
    participant X as Dependencies

    D->>P: SIGTERM
    P->>P: stop accepting connections
    P->>C: let in-flight requests finish (bounded)
    P->>X: close consumers (stop prefetch)
    P->>X: flush outbox
    P->>X: close broker, Redis, PostgreSQL
    P-->>D: exit 0
    Note over D,P: SIGKILL after SHUTDOWN_GRACE_MS if still alive
```

`SHUTDOWN_GRACE_MS` (default 15 s) must be **shorter** than the orchestrator's
`stop_grace_period` so the process exits before the platform kills it.

Order matters: consumer channels close before the broker connection, and the
outbox flushes before the database closes, otherwise an accepted message could
be lost.

## Resource limits

Suggested starting points for one instance:

| Service | CPU limit | Memory limit | Notes |
| --- | --- | --- | --- |
| api-gateway | 1.0 | 512 MiB | Scales horizontally |
| service-registry | 0.5 | 384 MiB | Probe concurrency drives memory |
| orchestrator | 1.0 | 512 MiB | In-memory per active execution |
| payment/inventory/notification | 0.5 | 384 MiB | Python + asyncpg pool |
| postgres | 2.0 | 2 GiB | `shared_buffers=256MB` in dev |
| redis | 0.5 | 300 MiB | `maxmemory 256mb` |
| rabbitmq | 1.0 | 1 GiB | Includes Erlang VM |

Requests should be ~50 % of limits so the scheduler can bin-pack.

## Security posture

* Containers run as non-root with a read-only root filesystem where possible
  (log output goes to stdout, so nothing is written to disk).
* No container is privileged; none mounts the Docker socket.
* The PostgreSQL, Redis and RabbitMQ ports are published to `127.0.0.1` in
  production-oriented overrides, not to `0.0.0.0`.
* Grafana anonymous access is disabled; the admin password comes from the
  environment.
* Secrets are injected as environment variables from the platform's secret store,
  never baked into an image.

## Scaling out

| Component | Approach | Constraint |
| --- | --- | --- |
| Gateway | Add replicas behind an L4/L7 balancer | None — stateless |
| Orchestrator | Add replicas | CAS on `version_lock`; recovery per instance |
| Registry | Add replicas | Probe lock prevents amplification |
| Microservices | Add replicas with unique `instance_id` | Register with distinct ids |
| PostgreSQL | Read replicas for reporting | Writes remain single-primary |
| Redis | Cluster | Lua scripts must be slot-aware (documented limitation) |

## Rolling updates

1. Deploy new service instances alongside old ones (different `instance_id`).
2. Registry sees both; the gateway routes to both; health probes gate traffic.
3. Old instances receive `SIGTERM`, drain, deregister.
4. The registry expires the old entries if deregistration is missed.

Schema changes are additive-first: add columns/indexes, backfill, deploy code,
then drop in a later release. The migration runner refuses to run a modified
applied file, which enforces append-only migrations.

## Production checklist

- [ ] `JWT_SECRET` and `SERVICE_AUTH_SECRET` generated with ≥ 32 random bytes
- [ ] Bootstrap admin password changed or the account removed
- [ ] `CORS_ORIGINS` restricted to known origins
- [ ] Database ports bound to a private interface
- [ ] `POSTGRES_PASSWORD` and `RABBITMQ_PASSWORD` rotated from defaults
- [ ] Grafana admin password set, anonymous access disabled
- [ ] `OTEL_ENABLED=true` with a reachable collector
- [ ] Alerting rules from `docs/OBSERVABILITY.md` applied
- [ ] Backups configured with a tested restore procedure
- [ ] Log aggregation shipping stdout
- [ ] Resource limits and requests set per service
- [ ] `SHUTDOWN_GRACE_MS` < orchestrator grace period

## Not implemented

* Kubernetes manifests / Helm chart (the compose files are the reference).
* Automatic horizontal scaling policies.
* Multi-region or disaster recovery.
* Infrastructure-as-code for the managed PostgreSQL/Redis/RabbitMQ.

These are deliberate: the repository demonstrates the application and its
packaging, not a specific cloud provider's deployment mechanism.

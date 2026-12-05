# ORBIT — Monitoring API

The monitoring surface exists so that an operator can answer three questions
without a database client:

1. Is the platform healthy right now?
2. What are the workflows doing?
3. What happened to a specific execution?

## Endpoints

### `GET /api/v1/monitoring/overview` (gateway)

Aggregates the gateway's own view: route inventory, identity counts, discovery
cache state, breaker states.

```jsonc
{
  "data": {
    "status": "UP",
    "controlPlane": { "routes": 3, "activeRoutes": 3, "users": 1, "clients": 1, "apiKeys": 1 },
    "discoveryCache": { "services": 3, "instances": 3 },
    "breakers": { "payment-service": { "state": "CLOSED", "failuresInWindow": 0 } },
    "timestamp": "2025-01-01T00:00:00.000Z"
  }
}
```

### `GET /api/v1/monitoring/services` (registry)

The fleet as the registry sees it: every service, every instance, with health
status, consecutive failure/success counters, last probe latency and expiry.

This is the authoritative answer to "which instances exist and are routable".
The gateway's view is a cache of this.

### `GET /api/v1/monitoring/workflows` (orchestrator)

Counts by state, plus the pending saga count and outbox backlog.

```jsonc
{
  "data": {
    "workflows": { "COMPLETED": 12, "FAILED": 3, "RUNNING": 1 },
    "pendingSagas": 0,
    "outboxPending": 0
  }
}
```

### `GET /api/v1/monitoring/metrics` (gateway)

A JSON projection of the most important counters for dashboards or CLI tools that
prefer JSON over the Prometheus text format. `/metrics` remains the canonical
Prometheus endpoint.

### `GET /api/v1/executions/{id}`

The full forensic view: the execution row, every step with its attempt count,
duration, resolved input, output and error, and the saga with its participants
and compensation records.

## Operational queries

```bash
TOKEN=$(grep ORBIT_ACCESS_TOKEN artifacts/seed.env | cut -d= -f2)

# Fleet health
curl -s -H "Authorization: Bearer $TOKEN" localhost:18080/api/v1/monitoring/overview | jq

# Services and instances
curl -s localhost:18081/api/v1/registry/services?includeInstances=true | jq '.data[].instances[] | {instanceId, healthStatus, status}'

# Workflow counts
curl -s -H "Authorization: Bearer $TOKEN" localhost:18082/api/v1/operations/stats | jq

# Failed executions
curl -s -H "Authorization: Bearer $TOKEN" "localhost:18082/api/v1/executions?status=FAILED" | jq '.data[].id'

# Sagas that need a human
curl -s -H "Authorization: Bearer $TOKEN" "localhost:18082/api/v1/sagas?status=COMPENSATION_FAILED" | jq
```

## Design note

The monitoring endpoints **read from the same tables the engine uses**. They are
not a parallel truth maintained by a separate pipeline, which is why they cannot
disagree with what actually happened. The cost is that a monitoring query hits the
primary database; for a very large deployment these would move to a read replica.

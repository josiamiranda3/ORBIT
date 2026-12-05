# ORBIT — Service Discovery

Discovery is the read path of the registry. This document covers the contract the
gateway and orchestrator rely on, and the strategies layered on top of it.

## Contract

```
GET /api/v1/discovery/{service_name}?version=&protocol=&strategy=&limit=
```

```jsonc
{
  "data": {
    "service": "inventory-service",
    "strategy": "WEIGHTED_ROUND_ROBIN",
    "instances": [
      { "id": "uuid", "instanceId": "inventory-1", "protocol": "http", "host": "localhost",
        "port": 18092, "basePath": "", "weight": 2, "version": "1.0.0",
        "healthStatus": "HEALTHY", "expiresAt": "..." }
    ],
    "selected": { "id": "uuid", "instanceId": "inventory-1", "...": "..." }
  }
}
```

* `404 SERVICE_NOT_FOUND` when the service was never registered.
* `200` with `instances: []` when the service exists but has no routable
  instance. This distinction matters: "unknown service" is a configuration bug,
  "no healthy instance" is an availability event, and they warrant different
  alerts.

## Eligibility

An instance is returned only when **all** hold:

| Condition | Why |
| --- | --- |
| `status = 'ACTIVE'` | Excludes expired and explicitly deregistered instances |
| `expires_at > now()` | The heartbeat stopped; the process is presumed gone |
| `health_status IN ('HEALTHY','DEGRADED')` | The prober has not ejected it |

`UNKNOWN` is excluded on purpose: a freshly registered instance has never been
probed, and routing to it would be routing on optimism.

## Strategies

| Strategy | Selection | Notes |
| --- | --- | --- |
| `ROUND_ROBIN` | Next index in a per-service cursor | Simple, even |
| `WEIGHTED_ROUND_ROBIN` | Smooth weighted rotation | A weight-2 instance receives twice the traffic, interleaved |
| `LEAST_CONNECTIONS` | Fewest in-flight requests | Requires live counters; used by the gateway, whose counters are real |

The registry returns the *set*, and optionally a `selected` instance computed
with the same `LoadBalancer` implementation the gateway uses. Consumers that
need to track their own in-flight counts (the gateway, for
`LEAST_CONNECTIONS`) fetch the set and choose locally.

### Why selection is duplicated

The gateway must apply its own breaker and in-flight state when choosing, so it
cannot accept a preselected instance. The registry still provides a selection
because operator tooling, the CLI and the demo scripts need "give me one healthy
instance" without implementing balancing.

## Caching

| Layer | TTL | Invalidation |
| --- | --- | --- |
| Registry Redis cache | 5 s (configurable) | Deleted on every registry write |
| Gateway in-process cache | 2 s (`GATEWAY_DISCOVERY_CACHE_MS`) | TTL + eviction of a failed instance |
| Gateway stale window | 30 s (`GATEWAY_DISCOVERY_STALE_MS`) | Used only when the registry is unreachable |

```mermaid
sequenceDiagram
    participant G as Gateway
    participant C as In-process cache
    participant R as Registry
    participant DB as PostgreSQL

    G->>C: lookup (fresh?)
    alt fresh
        C-->>G: instances
    else stale or missing
        G->>R: GET /discovery/{name}
        alt registry ok
            R->>DB: SELECT routable instances
            R-->>G: instances
            G->>C: store (TTL 2s)
        else registry unreachable
            G->>C: use stale entry (< 30s)
            Note over G: log gateway.discovery.stale
        end
    end
```

Stale-while-unreachable is the reason a registry restart does not stop the data
plane. It is bounded: after 30 seconds of registry unavailability the gateway
stops serving that service and returns `502`, because continuing to route on
increasingly old data is worse than failing.

## Client-side eviction

When a forwarded request fails at the connection level (`ECONNREFUSED`,
`ENOTFOUND`, `EHOSTUNREACH`), the gateway removes that instance from its
in-process cache immediately. It does not wait for the next health sweep: the
connection failure is stronger evidence than a scheduled probe, and the removal
is local, cheap and reversible on the next refresh.

## Registration from the consumer side

`orbit_shared.registry_client.RegistryClient` implements the discoverer's
counterpart:

```python
registry = RegistryClient(
    registry_url="http://service-registry:8081",
    service_name="payment-service",
    instance_id="payment-1",
    public_url="http://payment-service:8091",
    authenticator=service_authenticator,
    heartbeat_seconds=10,
    ttl_seconds=45,
)
registry.start()          # registers, then heartbeats forever
await registry.stop()     # deregisters on graceful shutdown
```

It is fire-and-forget on failure: a registry outage must not prevent a service
from starting and serving. It retries registration when a heartbeat reports the
registration is gone.

## Failure behaviour summary

| Scenario | Result |
| --- | --- |
| Registry down, gateway has fresh cache | Normal operation |
| Registry down, gateway has stale cache (< 30 s) | Degraded operation, logged |
| Registry down, cache older than 30 s | `502 UPSTREAM_UNAVAILABLE` |
| Redis down | Registry reads PostgreSQL directly |
| Instance stops heartbeating | Excluded once `expires_at` passes (TTL) |
| Instance heartbeats but fails probes | Excluded once the prober marks it unhealthy |
| Instance re-registers after recovery | Immediately eligible again, re-probed from scratch |

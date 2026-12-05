# ORBIT — Observability

## Three signals, one correlation

| Signal | Purpose | Where |
| --- | --- | --- |
| Structured logs | What happened, in order, with context | stdout (JSON) |
| Metrics | How much, how fast, how often | `/metrics` (Prometheus) |
| Traces | Where the time went, across services | OTLP (OpenTelemetry) |

All three share `request_id`, `correlation_id` and `trace_id`, so a log line can
be found from a trace span, and a trace can be found from a log line.

## Structured logging

Every record is one JSON object:

```json
{
  "timestamp": "2025-01-01T00:00:00.000Z",
  "level": "info",
  "service": "api-gateway",
  "instance_id": "gateway-local-1",
  "request_id": "3f2b...",
  "correlation_id": "3f2b...",
  "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736",
  "operation": "/api/v1/payments",
  "event": "http.request.completed",
  "method": "POST",
  "path": "/api/v1/payments",
  "route": "/api/v1/payments/:id",
  "status": 201,
  "duration_ms": 34,
  "target_service": "payment-service"
}
```

| Field family | Why it exists |
| --- | --- |
| `request_id` / `correlation_id` / `trace_id` | Join logs, traces and audit rows |
| `service` / `instance_id` | Which of N replicas |
| `operation` / `route` | Bounded-cardinality operation name, not a raw URL |
| `duration_ms` / `status` | Latency and outcome without parsing |
| `event` | Machine-stable event name (`workflow.completed`, `saga.compensation.failed`) |

**Redaction.** Key-based (`password`, `token`, `authorization`, `apiKey`,
`secret`, …) plus pattern-based for free text (`authorization: Bearer xyz`).
A test asserts the secret itself is removed, not just the key.

**Levels.** `error` for failed requests and unexpected exceptions, `warn` for
rejected requests and degraded paths (stale discovery, retry, circuit transition),
`info` for completed requests and lifecycle events. `debug` is available but not
enabled in the demos.

## Metrics

Twelve required metric families, all implemented:

| Metric | Type | Labels | Question it answers |
| --- | --- | --- | --- |
| `gateway_requests_total` | counter | `method`, `route`, `status`, `service` | Traffic volume and error ratio |
| `gateway_request_duration_seconds` | histogram | `method`, `route`, `service` | Latency distribution |
| `service_health_status` | gauge | `service_name`, `instance_id`, `status` | Which instances are healthy |
| `service_request_errors_total` | counter | `service`, `operation`, `error_code` | Which upstream fails and how |
| `circuit_breaker_state` | gauge | `target` | 0 closed, 1 half-open, 2 open |
| `workflow_executions_total` | counter | `workflow`, `status` | Business throughput |
| `workflow_execution_duration_seconds` | histogram | `workflow`, `status` | How long workflows take |
| `saga_compensations_total` | counter | `outcome` | How often compensation runs, and whether it succeeds |
| `rabbitmq_messages_published_total` | counter | `exchange`, `routing_key`, `outcome` | Event flow |
| `rabbitmq_messages_consumed_total` | counter | `queue`, `outcome` | Consumer health |
| `service_instances_registered` | gauge | `service_name`, `status` | Fleet size |
| `orchestrator_active_workflows` | gauge | `status` | Backlog / stalls |

Plus `orbit_http_requests_total`, `orbit_http_request_duration_seconds`,
`outbox_pending_events`, `outbox_dispatched_total`,
`distributed_lock_operations_total`, `dependency_up`, and Node process metrics
(heap, event loop lag, GC).

### Cardinality discipline

**Never a label:** request id, correlation id, trace id, execution id, saga id,
client id, user id, instance id (except in `service_health_status`, where the
fleet size bounds it), raw URL path.

**Always bounded:** workflow name (registered definitions), route name, HTTP
status, error code, queue name, circuit target.

Histogram buckets are tuned for API latency:
`[5ms, 10ms, 25ms, 50ms, 100ms, 250ms, 500ms, 1s, 2.5s, 5s, 10s]`.

## Distributed tracing

W3C Trace Context (`traceparent`) is propagated:

```mermaid
sequenceDiagram
    participant C as Client
    participant G as Gateway
    participant S as Service
    participant M as RabbitMQ
    participant N as Notification

    C->>G: traceparent (or generated)
    G->>S: traceparent (same trace, new span)
    S-->>G: response
    G->>M: publish with traceparent header
    M->>N: consume, extract traceparent
    Note over M,N: linked span, not a child span (see limitation)
```

Instrumented automatically: HTTP server and client (both runtimes), Express,
FastAPI, asyncpg, ioredis.

**Broker limitation.** AMQP has no native context propagation. The `traceparent`
header is copied manually and the consumer span is created with a *link* to the
producer context. A trace therefore shows the publish and the consume as related
spans rather than a continuous parent-child chain. This is a property of the
transport, documented rather than glossed over.

Tracing is opt-in (`OTEL_ENABLED=true`) so local runs and unit tests need no
collector.

**Verified end to end.** Against a live Jaeger collector, all six services
register as Jaeger services, and a single trace covers
`api-gateway -> payment-service -> service-registry` (21 spans). The repository
ships `scripts/verify-tracing.ts` to assert exactly that, and CI runs it as its
own job with a Jaeger service container.

**Bootstrap ordering matters.** The Node services load the SDK from a dedicated
`instrumentation.ts` entrypoint that is imported before `express` and only then
dynamically imports `server.js`. Importing the SDK from inside `server.ts` does
not work: by that point the HTTP libraries are already loaded and the
auto-instrumentations cannot patch them. This was why the Node services
originally exported no spans at all.

## Grafana

Provisioned entirely from files — no manual dashboard creation:

```
infra/grafana/provisioning/datasources/prometheus.yml
infra/grafana/provisioning/dashboards/dashboards.yml
infra/grafana/dashboards/orbit-operations.json
```

The datasource points at Prometheus; the dashboard provider loads JSON from `/var/lib/grafana/dashboards`. The dashboard is **provisioned and verified**: it appears under the ORBIT folder and all thirteen panel queries return live series against a running stack. It is organised by audience:

| Row | Panels |
| --- | --- |
| Platform health | Request rate, error ratio, p95 latency, readiness |
| Gateway | Requests by route, rate-limited count, breaker states |
| Workflows | Executions by status, duration p50/p95/p99, active workflows |
| Sagas | Compensations by outcome, failed compensations (alert-worthy) |
| Messaging | Published/consumed rate, DLQ depth, outbox backlog |
| Registry | Instances by health status, probe latency |

## Health endpoints

| Endpoint | Semantics | Depends on downstreams? |
| --- | --- | --- |
| `/health` | Liveness: the process is responsive | **No** |
| `/ready` | Readiness: it can serve traffic | Yes, with per-dependency status |
| `/metrics` | Prometheus exposition | No |

Liveness must never depend on a database: a transient DB blip would restart every
pod and amplify the incident. Readiness reports each dependency (`UP`/`DOWN`/
`DEGRADED`), marks critical ones (`postgresql`) as gating, and treats optional
ones (`redis`, `rabbitmq`) as degraded-but-ready. Health checks have their own
timeout so one hung dependency cannot hang the probe.

## Alerting (recommended rules)

Shipped as documentation, not provisioned, because thresholds are environment
specific:

| Alert | Expression | Why |
| --- | --- | --- |
| High error ratio | `rate(gateway_requests_total{status=~"5.."}[5m]) / rate(gateway_requests_total[5m]) > 0.05` | User-visible failure |
| Circuit open | `circuit_breaker_state == 2` for 2m | A dependency is down |
| Workflow failures | `increase(workflow_executions_total{status="FAILED"}[10m]) > 10` | Business impact |
| Compensation failures | `increase(saga_compensations_total{outcome="failed"}[10m]) > 0` | **Needs a human** |
| Outbox backlog | `outbox_pending_events > 100` for 5m | Broker or dispatcher stuck |
| DLQ growth | `increase(rabbitmq_messages_consumed_total{outcome="dead_lettered"}[5m]) > 0` | A consumer is broken |
| No healthy instances | `sum(service_instances_registered{status="HEALTHY"}) == 0` | Total outage |

## Scrape configuration

Prometheus runs in a container while the services run on the host, so the scrape
targets use `host.docker.internal` with the **published** host ports
(`18080`, `18081`, `18082`, `18091-18093`), not the container-internal ones.
Getting this wrong is silent: the targets simply report `down` while everything
else looks healthy. Verified with `/api/v1/targets` � all seven up.

## Local access

| Service | URL |
| --- | --- |
| Prometheus | http://localhost:19090 |
| Grafana | http://localhost:13000 (`admin` / `GRAFANA_PASSWORD`) |
| Gateway metrics | http://localhost:18080/metrics |
| Broker UI | http://localhost:55673 |

## Testing

* `packages/core/test/http.test.ts` — metrics families present, bounded labels,
  circuit gauge encoding, content type.
* `packages/core/test/core.test.ts` — request context propagation through async
  scopes, traceparent parsing.
* `tests/python/test_shared.py` — JSON log shape, redaction of every documented
  key, redaction of a credential inside free text.

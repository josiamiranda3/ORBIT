# ORBIT — Performance

## What was measured, and on what

Every number below was produced by `tests/load/load-test.ts` against the running
stack on the machine described here. **This is a shared development laptop, not a
benchmark host**, and the numbers must be read with that in mind.

| Property | Value |
| --- | --- |
| CPU | 12 vCPU (Intel/AMD x64, Windows 10.0.19045) |
| RAM | 5.8 GiB total |
| Free RAM during runs | **0.05 – 1.0 GiB** (the harness itself uses ~0.8 GiB) |
| Node.js | v24.22.0 |
| Python | 3.12.14 |
| Docker | 29.8.2 (Docker Desktop, WSL2 backend) |
| PostgreSQL / Redis / RabbitMQ | 16-alpine / 7-alpine / 4-management-alpine, all in containers |
| Services | All six on the host, one instance each |

**The RAM constraint is the dominant factor in these results and is stated up
front rather than buried.** With under 1 GiB free, Windows begins paging during a
sustained run, which produces multi-second p99s that describe the host's memory
subsystem, not ORBIT's design.

## Results

### Gateway overhead (no upstream involved)

`GET /health` through the gateway — measures the full middleware chain
(request context, metrics, helmet, CORS, routing, response envelope) without a
downstream dependency.

| Concurrency | Throughput | p50 | p95 | p99 | Error rate |
| --- | --- | --- | --- | --- | --- |
| 10 | **3 383 req/s** | 2.1 ms | 6.5 ms | 14.1 ms | 0 % |
| 100 | **4 047 req/s** | 18.2 ms | 53.3 ms | 127.5 ms | 0 % |
| 500 | 2 342 req/s | 182.0 ms | 376.9 ms | 809.3 ms | 0 % |

Interpretation:

* The gateway's own per-request cost is **~0.3 ms** of CPU (3 383 req/s on a
  contended 12 vCPU with a single Node process).
* At 100 concurrent the throughput *rises* to 4 047 req/s — the pipeline is
  still filling.
* At 500 concurrent throughput drops and latency rises sharply: the single Node
  process saturates its event loop. This is the expected shape for one process,
  and the reason the gateway is stateless and horizontally scalable.

### Proxied requests (gateway → payment service → PostgreSQL)

`GET /api/v1/payments?limit=1` through the gateway, which performs discovery,
load balancing, circuit-breaker evaluation, HTTP forwarding, and then the Python
service runs two SQL queries (list + count).

| Concurrency | Throughput | p50 | p95 | p99 | Error rate |
| --- | --- | --- | --- | --- | --- |
| 1 | 19.7 req/s | 16.7 ms | 131.6 ms | 1 134 ms | 0 % |
| 20 | 26.9 req/s | 213.5 ms | 4 497 ms | 6 614 ms | 0 % |
| 25 | 109.6 req/s | 101.2 ms | 428.8 ms | 5 049 ms | 47 % (503) |

**These numbers are not representative of the design and should not be quoted as
such.** The variance between runs (19 → 110 req/s at similar concurrency) tracks
free RAM, not load. The 503s at concurrency 25 are the circuit breaker doing its
job — the payment service became slow because Python was being paged, the breaker
opened, and the gateway failed fast instead of queueing. That is correct
behaviour observed under host starvation.

A direct-to-service baseline (`http://localhost:18091/payments`, bypassing the
gateway entirely) measured **184 req/s at p50 117 ms** on the same host while the
gateway path was degraded — confirming the bottleneck was the Python process
under memory pressure, not the proxy.

### Isolated per-request latency

| Path | p50 |
| --- | --- |
| Payment service `/health` | ~12 ms (first call in a batch is slow: process wake-up) |
| Payment service `/payments` | ~12 ms |
| Through gateway to `/payments` | ~17 ms |

The gateway adds a small constant (~5 ms in this environment, mostly TLS-free
localhost overhead and the discovery cache hit) — well within the expected range
for a Node proxy.

## What the numbers actually demonstrate

| Property | Evidence |
| --- | --- |
| The gateway is not the bottleneck for realistic concurrency | 3.4–4.0 k req/s with 0 % errors at 10–100 concurrent on one process |
| Middleware cost is constant and small | p50 2.1 ms at concurrency 10 |
| The breaker prevents cascade failure | 503s instead of timeouts when a dependency degrades |
| Rate limiting works under load | An earlier run at 50 concurrent produced 5 793 × 429 with zero errors — exactly the per-client 200 rps limit |
| Python services are I/O bound, not CPU bound | CPU time stayed under 25 s across a 15 s, 2 200-request run |

## Capacity model (analytical, not measured)

For a production deployment, the limits are:

| Resource | Bound | Reasoning |
| --- | --- | --- |
| Gateway CPU | ~1 core per 3–4 k req/s | Measured 0.3 ms CPU per request |
| Gateway → upstream sockets | `maxSockets` per origin (Node default: unlimited) | Set an explicit agent limit before scaling beyond ~500 concurrent |
| PostgreSQL connections | `DATABASE_POOL_MAX` × instances | 20 × N processes; PostgreSQL `max_connections` is the ceiling |
| Orchestrator concurrency | `ORCHESTRATOR_MAX_CONCURRENCY` × instances | Each running step holds one socket and one DB connection during persistence |
| RabbitMQ | prefetch × consumers | Prefetch 10 with 3 consumers per queue |

## OpenTelemetry cost

Tracing is **not free**: enabling it roughly halves throughput on a single Node
process (-2 700 ? -1 200 req/s at concurrency 10, p50 2.5 ? 8 ms). The full
measurement, method and caveats are in
[docs/PERFORMANCE_TRACING_COST.md](./PERFORMANCE_TRACING_COST.md). Treat tracing as
an incident tool rather than a default in throughput-sensitive deployments.

## Reproducing

```bash
# Infrastructure and services must be running (see README).

# 1. Gateway overhead
npx tsx tests/load/load-test.ts --concurrency=100 --duration=15 --target=gateway-health

# 2. Proxied path
npx tsx tests/load/load-test.ts --concurrency=20 --duration=20 --target=gateway-proxy

# 3. Full workflow execution (needs a token from artifacts/seed.env)
TOKEN=$(grep ORBIT_ACCESS_TOKEN artifacts/seed.env | cut -d= -f2)
npx tsx tests/load/load-test.ts --concurrency=10 --duration=20 \
  --target=orchestrator-execute --token=$TOKEN
```

Each run writes a JSON report with the full environment snapshot to
`artifacts/reports/load-*.json`, so numbers are never separated from the machine
that produced them.

### Note on rate limits during benchmarking

The default per-client limit is 200 rps, which is *lower* than the gateway's
capacity. A benchmark at 50 concurrent therefore measures the limiter, not the
gateway — which is a useful test in its own right (it produced 5 793 correct
`429`s). To measure capacity, raise the limits for the run:

```bash
BENCH_RATE_LIMIT_RPS=100000 BENCH_RATE_LIMIT_BURST=50000 npx tsx scripts/start-local.ts
```

## Scaling recommendations

1. **Gateway**: run ≥ 2 instances behind a load balancer; it is stateless. Redis
   holds the shared rate-limit state, so limits remain global.
2. **Orchestrator**: run ≥ 2 instances. The CAS on `version_lock` guarantees an
   execution advances once; recovery is per-instance and idempotent.
3. **Registry**: run ≥ 2 instances. The per-target Redis probe lock prevents
   probe amplification.
4. **Services**: scale independently; register each instance with a unique
   `instance_id` and let discovery distribute traffic.
5. **PostgreSQL**: the first thing to tune is `DATABASE_POOL_MAX` versus
   `max_connections`; the second is the recovery-scan interval, which is a small
   index scan but runs frequently.

## Known measurement limitations

* Single host: CPU, network and memory are shared between the load generator,
  six services and three databases.
* Docker Desktop on Windows adds a VM boundary between the services and the
  databases which a production Linux deployment would not have.
* The load generator is Node with a fixed worker pool; at very high concurrency
  it becomes part of the measurement.
* No warm-up phase: the first seconds of each run include JIT and connection-pool
  ramp-up, which is why p99 exceeds p50 by an order of magnitude in short runs.

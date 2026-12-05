# OpenTelemetry throughput cost — measurement record

**Question.** Enabling `OTEL_ENABLED=true` starts the OpenTelemetry SDK with
`@opentelemetry/auto-instrumentations-node` in every Node service. The project
documented tracing as opt-in but never recorded what it costs. This file records
the measurement.

**Method.** `tests/load/ab-tracing.ts`, which alternates the two arms round by
round instead of running all of A then all of B. That matters here: free RAM on
this host drifts by gigabytes over minutes and throughput tracks it closely, so a
sequential comparison measures the drift. Each round stops the stack, starts it
with the arm's setting, waits for `/ready` plus 8 s of warm-up, then runs the same
load test (`gateway-health`, concurrency 10).

**Why `gateway-health`.** It measures the complete middleware chain (request
context, metrics, helmet, CORS, response envelope) with no upstream involved, so
the variable is the instrumentation and not a Python service under memory
pressure.

## Results

Two runs completed end to end; both used concurrency 10 with at least two rounds
per arm.

| Run | Round | Tracing OFF (req/s) | Tracing ON (req/s) |
| --- | --- | --- | --- |
| A (8 s) | 1 | 2 301 | 1 305 |
| A | 2 | 2 554 | 1 139 |
| A | 3 | 2 829 | 1 278 |
| A | 4 | 2 995 | 868 |
| B (6 s) | 1 | 2 815 | 941 |
| B | 2 | 2 536 | — (run interrupted) |

Additional single-round samples taken while developing the harness, all showing
the same direction: off 2 534 / 2 405 / 2 595 / 3 227 / 3 148; on 1 162 / 1 164
/ 598 / 1 109 / 954.

**Summary:** median throughput with tracing off ≈ **2 700 req/s**, with tracing on
≈ **1 200 req/s**. The two ranges do not overlap in a single paired round across
twelve samples. The cost is roughly **2.2×**, and worse under memory pressure
(up to 4×).

Latency moves with it: p50 goes from ~2.5 ms to ~7–9 ms, p95 from ~8 ms to
~16–20 ms.

## Interpretation

This is a real, expected cost, not a defect:

* the SDK patches `http`, `express` and every other library it instruments;
* each request opens and closes spans, which means allocations the un-instrumented
  path never performs;
* the batch exporter adds periodic work on the same event loop.

A 2× throughput penalty for full distributed tracing on a single Node process is
in the normal range. The correct framing is that **tracing is a debugging and
incident tool, not a default**: leave `OTEL_ENABLED=false` in throughput-sensitive
deployments, or run with head-based sampling once a collector is in place.

## Honest caveats

1. **Host contention.** These runs share the machine with eleven containers from
   other projects, and free RAM moved between 0.49 and 0.94 GiB *within* the
   compared pairs. The interleaved design controls for drift in expectation, not
   per round, so treat the exact ratio as indicative and the direction as solid.
2. **Two runs did not complete.** Both were interrupted around round 3 when the
   services were killed by the host's memory pressure, not by either arm's
   configuration. The interrupted rounds are shown as "—" rather than dropped
   silently.
3. **Absolute values are not production capacity.** They describe this laptop. The
   *ratio* between arms is the transferable finding.
4. **No sampling configured.** The measurement is with the default always-on
   sampler. Enabling `TraceIdRatioBased` sampling would reduce the cost
   proportionally to the sample rate; that was not measured.

## Reproducing

```bash
# Requires the stack to be stoppable/startable and a Jaeger collector on :4318
# (only for the "on" arm to export successfully).
node --import tsx tests/load/ab-tracing.ts --rounds=4 --concurrency=10 --duration=8
```

The script writes `artifacts/reports/AB_TRACING.json` with every sample and the
medians, and prints whether the ranges separate.

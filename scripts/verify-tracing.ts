/**
 * ORBIT — distributed tracing verification.
 *
 * Proves that the W3C trace context actually propagates across services by:
 *   1. generating traffic that traverses gateway -> registry -> service,
 *   2. querying the Jaeger API,
 *   3. asserting that a single trace contains spans from more than one service.
 *
 * This requires a collector. Start one with:
 *   docker run -d --name orbit-jaeger -p 16686:16686 -p 14318:4318 \
 *     -e COLLECTOR_OTLP_ENABLED=true jaegertracing/all-in-one:1.62.0
 * and run the services with:
 *   OTEL_ENABLED=true OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:14318
 *
 * Usage: npx tsx scripts/verify-tracing.ts
 */
import { mkdir, writeFile } from 'node:fs/promises';
import path from 'node:path';

const JAEGER = process.env['JAEGER_URL'] ?? 'http://localhost:16686';
const GATEWAY = 'http://localhost:18080';

interface Evidence {
  check: string;
  ok: boolean;
  detail: string;
}

const evidence: Evidence[] = [];

function record(check: string, ok: boolean, detail: string): void {
  evidence.push({ check, ok, detail });
  console.log(`${ok ? '\u2714' : '\u2718'} ${check} — ${detail}`);
}

interface JaegerTrace {
  traceID: string;
  spans: Array<{ operationName: string; startTime: number; processID: string }>;
  processes: Record<string, { serviceName: string }>;
}

async function main(): Promise<void> {
  console.log('=== ORBIT distributed tracing verification ===\n');

  // --- 1. Collector reachable ---------------------------------------------
  let services: string[] = [];
  try {
    const response = await fetch(`${JAEGER}/api/services`, { signal: AbortSignal.timeout(8_000) });
    const body = (await response.json()) as { data?: string[] };
    services = body.data ?? [];
    record('Jaeger collector reachable', true, JAEGER);
  } catch (error) {
    record('Jaeger collector reachable', false, error instanceof Error ? error.message : 'unreachable');
    process.exit(1);
  }

  // --- 2. Every service reports spans -------------------------------------
  const expected = ['api-gateway', 'service-registry', 'orchestrator', 'payment-service', 'inventory-service', 'notification-service'];
  const reporting = expected.filter((service) => services.includes(service));
  record('each service exports spans', reporting.length === expected.length, `${reporting.length}/${expected.length}: ${reporting.join(', ')}`);

  // --- 3. Generate traversing traffic -------------------------------------
  // A proxied GET traverses gateway -> discovery (registry) -> service, which is
  // the path whose trace continuity actually matters.
  for (let index = 0; index < 3; index += 1) {
    await fetch(`${GATEWAY}/api/v1/payments?limit=1`, { signal: AbortSignal.timeout(10_000) }).catch(() => undefined);
  }
  console.log('\ntraffic generated; waiting for the exporter batch...');
  await new Promise((resolve) => setTimeout(resolve, 12_000));

  // --- 4. Find a trace that crosses services ------------------------------
  const traces: JaegerTrace[] = [];
  for (const service of ['api-gateway', 'orchestrator']) {
    try {
      const response = await fetch(`${JAEGER}/api/traces?service=${service}&limit=40&lookback=10m`, { signal: AbortSignal.timeout(15_000) });
      const body = (await response.json()) as { data?: JaegerTrace[] };
      traces.push(...(body.data ?? []));
    } catch {
      /* try the next service */
    }
  }

  const crossService = traces.find((trace) => {
    const names = new Set(Object.values(trace.processes).map((process) => process.serviceName));
    return names.size > 1;
  });

  if (crossService) {
    const names = [...new Set(Object.values(crossService.processes).map((process) => process.serviceName))];
    record('a single trace spans multiple services', true, `${crossService.traceID}: ${names.join(' -> ')} (${crossService.spans.length} spans)`);
    const operations = crossService.spans.sort((a, b) => a.startTime - b.startTime).map((span) => span.operationName).slice(0, 8);
    record('the trace contains a request span', operations.some((name) => name.startsWith('GET') || name.startsWith('POST')), operations.join(', '));
  } else {
    record('a single trace spans multiple services', false, `no cross-service trace among ${traces.length} sampled traces`);
  }

  const passed = evidence.filter((item) => item.ok).length;
  console.log(`\n=== ${passed}/${evidence.length} tracing checks passed ===`);

  await mkdir(path.join(process.cwd(), 'artifacts', 'reports'), { recursive: true });
  await writeFile(
    path.join(process.cwd(), 'artifacts', 'reports', 'TRACING_EVIDENCE.json'),
    JSON.stringify({ checks: evidence, services, crossServiceTrace: crossService?.traceID ?? null }, null, 2),
  );
  process.exit(passed === evidence.length ? 0 : 1);
}

main().catch((error: unknown) => {
  console.error('tracing verification failed', error);
  process.exit(1);
});


/**
 * ORBIT — distributed tracing verification.
 *
 * Verifies that W3C trace context is exported and that requests produce
 * traces across the ORBIT services.
 *
 * Requirements:
 * - Jaeger all-in-one with OTLP enabled.
 * - ORBIT services running with OTEL_ENABLED=true.
 *
 * Usage:
 *   npx tsx scripts/verify-tracing.ts
 *
 * Environment:
 *   JAEGER_URL=http://localhost:16686
 *   GATEWAY_URL=http://localhost:18080
 */
import { mkdir, writeFile } from 'node:fs/promises';
import path from 'node:path';

const JAEGER = process.env['JAEGER_URL'] ?? 'http://localhost:16686';
const GATEWAY = process.env['GATEWAY_URL'] ?? 'http://localhost:18080';

const EXPECTED_SERVICES = [
  'api-gateway',
  'service-registry',
  'orchestrator',
  'payment-service',
  'inventory-service',
  'notification-service',
] as const;

const SERVICE_ENDPOINTS = [
  { name: 'api-gateway', url: `${GATEWAY}/health` },
  { name: 'service-registry', url: 'http://localhost:18081/health' },
  { name: 'orchestrator', url: 'http://localhost:18082/health' },
  { name: 'payment-service', url: 'http://localhost:18091/health' },
  { name: 'inventory-service', url: 'http://localhost:18092/health' },
  { name: 'notification-service', url: 'http://localhost:18093/health' },
] as const;

const REQUEST_TIMEOUT_MS = 8_000;
const EXPORT_WAIT_MS = 2_000;
const MAX_EXPORT_ATTEMPTS = 15;

interface Evidence {
  check: string;
  ok: boolean;
  detail: string;
}

interface JaegerServicesResponse {
  data?: string[];
}

interface JaegerTrace {
  traceID: string;
  spans: Array<{
    operationName: string;
    startTime: number;
    processID: string;
  }>;
  processes: Record<string, { serviceName: string }>;
}

interface JaegerTracesResponse {
  data?: JaegerTrace[];
}

const evidence: Evidence[] = [];

function record(check: string, ok: boolean, detail: string): void {
  evidence.push({ check, ok, detail });

  console.log(
    `${ok ? '\u2714' : '\u2718'} ${check} — ${detail}`,
  );
}

async function sleep(milliseconds: number): Promise<void> {
  await new Promise((resolve) => setTimeout(resolve, milliseconds));
}

async function getJaegerServices(): Promise<string[]> {
  const response = await fetch(`${JAEGER}/api/services`, {
    signal: AbortSignal.timeout(REQUEST_TIMEOUT_MS),
  });

  if (!response.ok) {
    throw new Error(
      `Jaeger returned HTTP ${response.status} while listing services`,
    );
  }

  const body = (await response.json()) as JaegerServicesResponse;
  return body.data ?? [];
}

/**
 * Generate requests before inspecting Jaeger's service list.
 *
 * Jaeger only lists services after receiving spans from them. Checking
 * /api/services before producing traffic can therefore produce a false
 * 0/6 result even when the collector is healthy.
 */
async function generateTraffic(): Promise<void> {
  console.log('\n=== Generating tracing traffic ===');

  for (const endpoint of SERVICE_ENDPOINTS) {
    try {
      const response = await fetch(endpoint.url, {
        signal: AbortSignal.timeout(REQUEST_TIMEOUT_MS),
      });

      console.log(
        `[traffic] ${endpoint.name}: HTTP ${response.status}`,
      );
    } catch (error) {
      console.warn(
        `[traffic] ${endpoint.name}: ${error instanceof Error ? error.message : String(error)}`,
      );
    }
  }

  // Exercise the gateway's business route as well. This is the request
  // intended to produce a trace across gateway and downstream services.
  for (let index = 0; index < 5; index += 1) {
    try {
      const response = await fetch(
        `${GATEWAY}/api/v1/payments?limit=1`,
        { signal: AbortSignal.timeout(REQUEST_TIMEOUT_MS) },
      );

      console.log(
        `[traffic] gateway payments request ${index + 1}: HTTP ${response.status}`,
      );
    } catch (error) {
      console.warn(
        `[traffic] gateway payments request ${index + 1}: ${error instanceof Error ? error.message : String(error)}`,
      );
    }
  }
}

async function waitForExportedServices(): Promise<string[]> {
  let services: string[] = [];

  console.log('\n=== Waiting for spans to reach Jaeger ===');

  for (let attempt = 1; attempt <= MAX_EXPORT_ATTEMPTS; attempt += 1) {
    try {
      services = await getJaegerServices();

      const reporting = EXPECTED_SERVICES.filter((service) =>
        services.includes(service),
      );

      console.log(
        `[Jaeger] attempt ${attempt}/${MAX_EXPORT_ATTEMPTS}: ${reporting.length}/${EXPECTED_SERVICES.length} expected services`,
      );

      if (reporting.length === EXPECTED_SERVICES.length) {
        break;
      }
    } catch (error) {
      console.warn(
        `[Jaeger] attempt ${attempt}: ${error instanceof Error ? error.message : String(error)}`,
      );
    }

    if (attempt < MAX_EXPORT_ATTEMPTS) {
      await sleep(EXPORT_WAIT_MS);
    }
  }

  return services;
}

async function getTraces(service: string): Promise<JaegerTrace[]> {
  const url = new URL('/api/traces', JAEGER);
  url.searchParams.set('service', service);
  url.searchParams.set('limit', '100');
  url.searchParams.set('lookback', '10m');

  const response = await fetch(url, {
    signal: AbortSignal.timeout(15_000),
  });

  if (!response.ok) {
    throw new Error(
      `Jaeger returned HTTP ${response.status} for service ${service}`,
    );
  }

  const body = (await response.json()) as JaegerTracesResponse;
  return body.data ?? [];
}

async function findCrossServiceTrace(): Promise<JaegerTrace | undefined> {
  const tracesById = new Map<string, JaegerTrace>();

  // Query each service independently. This avoids depending on a single
  // service being selected as the root of the trace.
  for (const service of EXPECTED_SERVICES) {
    try {
      const traces = await getTraces(service);

      for (const trace of traces) {
        tracesById.set(trace.traceID, trace);
      }
    } catch (error) {
      console.warn(
        `[Jaeger] Could not query ${service}: ${error instanceof Error ? error.message : String(error)}`,
      );
    }
  }

  return [...tracesById.values()].find((trace) => {
    const serviceNames = new Set(
      Object.values(trace.processes).map(
        (processInfo) => processInfo.serviceName,
      ),
    );

    return serviceNames.size > 1;
  });
}

async function main(): Promise<void> {
  console.log('=== ORBIT distributed tracing verification ===\n');
  console.log(`Jaeger: ${JAEGER}`);
  console.log(`Gateway: ${GATEWAY}`);

  let collectorReachable = false;
  let services: string[] = [];
  let crossService: JaegerTrace | undefined;

  // 1. Verify collector availability.
  try {
    services = await getJaegerServices();
    collectorReachable = true;

    record(
      'Jaeger collector reachable',
      true,
      `${JAEGER}; ${services.length} service(s) initially registered`,
    );
  } catch (error) {
    record(
      'Jaeger collector reachable',
      false,
      error instanceof Error ? error.message : String(error),
    );
  }

  if (collectorReachable) {
    // 2. Generate traffic before checking the service list.
    await generateTraffic();

    // 3. Wait for asynchronous OTLP batch export.
    services = await waitForExportedServices();

    const reporting = EXPECTED_SERVICES.filter((service) =>
      services.includes(service),
    );

    record(
      'each service exports spans',
      reporting.length === EXPECTED_SERVICES.length,
      `${reporting.length}/${EXPECTED_SERVICES.length}: ${reporting.join(', ') || 'none'}`,
    );

    // 4. Find a trace containing spans from multiple services.
    await sleep(2_000);

    try {
      crossService = await findCrossServiceTrace();
    } catch (error) {
      console.warn(
        `[Jaeger] Trace search failed: ${error instanceof Error ? error.message : String(error)}`,
      );
    }

    if (crossService) {
      const names = [
        ...new Set(
          Object.values(crossService.processes).map(
            (processInfo) => processInfo.serviceName,
          ),
        ),
      ];

      record(
        'a single trace spans multiple services',
        true,
        `${crossService.traceID}: ${names.join(' -> ')} (${crossService.spans.length} spans)`,
      );

      const operations = [...crossService.spans]
        .sort((a, b) => a.startTime - b.startTime)
        .map((span) => span.operationName)
        .slice(0, 12);

      const hasRequestSpan = operations.some((name) =>
        /^(GET|POST|PUT|PATCH|DELETE)\b/.test(name),
      );

      record(
        'the trace contains a request span',
        hasRequestSpan,
        operations.join(', ') || 'no operations found',
      );
    } else {
      record(
        'a single trace spans multiple services',
        false,
        'No cross-service trace found in the sampled services',
      );
    }
  } else {
    record(
      'each service exports spans',
      false,
      'Not checked because Jaeger is unreachable',
    );

    record(
      'a single trace spans multiple services',
      false,
      'Not checked because Jaeger is unreachable',
    );

    record(
      'the trace contains a request span',
      false,
      'Not checked because Jaeger is unreachable',
    );
  }

  // 5. Persist evidence even when one or more checks fail.
  const passed = evidence.filter((item) => item.ok).length;
  const total = evidence.length;

  const reportPath = path.join(
    process.cwd(),
    'artifacts',
    'reports',
    'TRACING_EVIDENCE.json',
  );

  await mkdir(path.dirname(reportPath), { recursive: true });

  await writeFile(
    reportPath,
    JSON.stringify(
      {
        timestamp: new Date().toISOString(),
        jaegerUrl: JAEGER,
        checks: evidence,
        services,
        expectedServices: EXPECTED_SERVICES,
        crossServiceTrace: crossService?.traceID ?? null,
      },
      null,
      2,
    ),
    'utf8',
  );

  console.log(`\nEvidence written to: ${reportPath}`);
  console.log(`\n=== ${passed}/${total} tracing checks passed ===`);

  if (passed !== total) {
    process.exitCode = 1;
  }
}

main().catch((error: unknown) => {
  console.error('Tracing verification failed:', error);
  process.exitCode = 1;
});

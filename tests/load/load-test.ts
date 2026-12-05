/**
 * ORBIT — load test.
 *
 * Drives the gateway (and optionally the orchestrator) at increasing concurrency
 * and reports throughput, latency percentiles, error rate, and resource usage.
 *
 * Design notes:
 * - Concurrency is controlled by a fixed worker pool, not by firing N requests
 *   at once: the latter measures the OS scheduler, not the system.
 * - Percentiles use a sorted reservoir of every sample (bounded by the run
 *   length), so p99 is a real observation, not an interpolation over buckets.
 * - Queue depth is sampled from the RabbitMQ management API before and after.
 *
 * Usage:
 *   npx tsx tests/load/load-test.ts --concurrency=100 --duration=20
 *   npx tsx tests/load/load-test.ts --concurrency=500 --duration=30 --target=gateway
 */
import { cpus, freemem, totalmem, loadavg } from 'node:os';
import { mkdir, writeFile } from 'node:fs/promises';
import path from 'node:path';

interface Options {
  concurrency: number;
  durationSeconds: number;
  target: 'gateway-health' | 'gateway-proxy' | 'orchestrator-execute';
  token: string;
}

interface Sample {
  status: number;
  durationMs: number;
}

function parseOptions(): Options {
  const arg = (name: string, fallback: string): string => {
    const found = process.argv.find((value) => value.startsWith(`--${name}=`));
    return found ? found.split('=')[1] ?? fallback : fallback;
  };
  return {
    concurrency: Number(arg('concurrency', '100')),
    durationSeconds: Number(arg('duration', '15')),
    target: arg('target', 'gateway-health') as Options['target'],
    token: arg('token', process.env['ORBIT_ACCESS_TOKEN'] ?? ''),
  };
}

const GATEWAY = process.env['ORBIT_GATEWAY'] ?? 'http://localhost:18080';
const ORCHESTRATOR = process.env['ORBIT_ORCHESTRATOR'] ?? 'http://localhost:18082';

function percentile(sorted: number[], value: number): number {
  if (sorted.length === 0) return 0;
  const index = Math.min(sorted.length - 1, Math.max(0, Math.ceil((value / 100) * sorted.length) - 1));
  return sorted[index] ?? 0;
}

function requestFor(options: Options, counter: number): { url: string; init: RequestInit } {
  switch (options.target) {
    case 'gateway-proxy':
      return { url: `${GATEWAY}/api/v1/payments?limit=5`, init: { method: 'GET' } };
    case 'orchestrator-execute':
      return {
        url: `${ORCHESTRATOR}/api/v1/workflows/order-fulfillment/execute`,
        init: {
          method: 'POST',
          headers: { 'content-type': 'application/json', authorization: `Bearer ${options.token}` },
          body: JSON.stringify({
            input: {
              orderId: `LOAD-${Date.now()}-${counter}`,
              amountCents: 24900,
              currency: 'BRL',
              customerEmail: 'load@example.com',
              items: [{ sku: 'SKU-KEYBOARD-001', quantity: 1, unit_price_cents: 24900 }],
              correlationId: `load-${counter}`,
            },
          }),
        },
      };
    case 'gateway-health':
    default:
      return { url: `${GATEWAY}/health`, init: { method: 'GET' } };
  }
}

async function sampleQueueDepth(): Promise<Record<string, number>> {
  const base = process.env['RABBITMQ_MANAGEMENT_URL'] ?? 'http://localhost:55673';
  const user = process.env['RABBITMQ_USER'] ?? 'orbit';
  const password = process.env['RABBITMQ_PASSWORD'] ?? 'orbit_local_password';
  const auth = Buffer.from(`${user}:${password}`).toString('base64');
  try {
    const response = await fetch(`${base}/api/queues`, { headers: { authorization: `Basic ${auth}` } });
    if (!response.ok) return {};
    const queues = (await response.json()) as Array<{ name: string; messages: number }>;
    return Object.fromEntries(queues.map((queue) => [queue.name, queue.messages]));
  } catch {
    return {};
  }
}

async function main(): Promise<void> {
  const options = parseOptions();
  if (options.target === 'orchestrator-execute' && !options.token) {
    throw new Error('orchestrator-execute requires --token=<access token> (see artifacts/seed.env)');
  }

  console.log(`ORBIT load test — target=${options.target} concurrency=${options.concurrency} duration=${options.durationSeconds}s`);
  console.log(`Environment: ${cpus().length} vCPU, ${(totalmem() / 1024 ** 3).toFixed(1)} GiB RAM, ${process.platform} ${process.arch}`);
  console.log(`Load average before: ${loadavg().map((value) => value.toFixed(2)).join(', ')}`);
  console.log(`Free memory before: ${(freemem() / 1024 ** 3).toFixed(2)} GiB`);

  const queueBefore = await sampleQueueDepth();
  const samples: Sample[] = [];
  let counter = 0;
  let stop = false;
  const deadline = Date.now() + options.durationSeconds * 1_000;

  const worker = async (): Promise<void> => {
    while (!stop && Date.now() < deadline) {
      counter += 1;
      const { url, init } = requestFor(options, counter);
      const startedAt = performance.now();
      try {
        const response = await fetch(url, { ...init, signal: AbortSignal.timeout(15_000) });
        await response.arrayBuffer();
        samples.push({ status: response.status, durationMs: performance.now() - startedAt });
      } catch {
        samples.push({ status: 0, durationMs: performance.now() - startedAt });
      }
    }
  };

  const startedAt = Date.now();
  const workers = Array.from({ length: options.concurrency }, () => worker());
  await Promise.all(workers);
  stop = true;
  const elapsedMs = Date.now() - startedAt;

  const queueAfter = await sampleQueueDepth();

  const durations = samples.map((sample) => sample.durationMs).sort((a, b) => a - b);
  const errors = samples.filter((sample) => sample.status === 0 || sample.status >= 500).length;
  const success = samples.length - errors;

  const report = {
    target: options.target,
    concurrency: options.concurrency,
    durationSeconds: Number((elapsedMs / 1000).toFixed(2)),
    requests: samples.length,
    success,
    errors,
    errorRate: samples.length === 0 ? 0 : Number(((errors / samples.length) * 100).toFixed(2)),
    throughputRps: Number((samples.length / (elapsedMs / 1000)).toFixed(1)),
    latencyMs: {
      min: Number((durations[0] ?? 0).toFixed(2)),
      p50: Number(percentile(durations, 50).toFixed(2)),
      p95: Number(percentile(durations, 95).toFixed(2)),
      p99: Number(percentile(durations, 99).toFixed(2)),
      max: Number((durations[durations.length - 1] ?? 0).toFixed(2)),
      mean: Number((durations.reduce((sum, value) => sum + value, 0) / Math.max(1, durations.length)).toFixed(2)),
    },
    statusDistribution: samples.reduce<Record<string, number>>((accumulator, sample) => {
      const key = String(sample.status);
      accumulator[key] = (accumulator[key] ?? 0) + 1;
      return accumulator;
    }, {}),
    queueDepthBefore: queueBefore,
    queueDepthAfter: queueAfter,
    environment: {
      platform: `${process.platform} ${process.arch}`,
      cpuCount: cpus().length,
      cpuModel: cpus()[0]?.model ?? 'unknown',
      totalMemoryGiB: Number((totalmem() / 1024 ** 3).toFixed(1)),
      freeMemoryGiBBefore: Number((freemem() / 1024 ** 3).toFixed(2)),
      freeMemoryGiBAfter: Number((freemem() / 1024 ** 3).toFixed(2)),
      loadAverageAfter: loadavg().map((value) => Number(value.toFixed(2))),
      nodeVersion: process.version,
    },
    measuredAt: new Date().toISOString(),
  };

  console.log('\n--- results ---');
  console.log(`requests      : ${report.requests}`);
  console.log(`throughput    : ${report.throughputRps} req/s`);
  console.log(`error rate    : ${report.errorRate}%`);
  console.log(`latency p50   : ${report.latencyMs.p50} ms`);
  console.log(`latency p95   : ${report.latencyMs.p95} ms`);
  console.log(`latency p99   : ${report.latencyMs.p99} ms`);
  console.log(`status        : ${JSON.stringify(report.statusDistribution)}`);
  console.log(`free memory   : ${report.environment.freeMemoryGiBAfter} GiB`);

  await mkdir(path.join(process.cwd(), 'artifacts', 'reports'), { recursive: true });
  const stamp = new Date().toISOString().replace(/[:.]/g, '-');
  const file = path.join(process.cwd(), 'artifacts', 'reports', `load-${options.target}-${options.concurrency}-${stamp}.json`);
  await writeFile(file, JSON.stringify(report, null, 2));
  console.log(`\nreport written to ${path.relative(process.cwd(), file)}`);
}

main().catch((error: unknown) => {
  console.error('load test failed', error);
  process.exit(1);
});

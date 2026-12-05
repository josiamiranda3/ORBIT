/**
 * Interleaved A/B benchmark: does enabling OpenTelemetry tracing cost throughput?
 *
 * The naive approach (run all A, then all B) is invalid on this host: free RAM
 * drifts by gigabytes over minutes and throughput tracks it closely, so any
 * sequential comparison measures the drift rather than the variable. This script
 * alternates A and B, which distributes the drift across both arms, and reports
 * medians plus the full sample set so the overlap is visible.
 *
 * Usage: npx tsx tests/load/ab-tracing.ts --rounds=5 --concurrency=10 --duration=8
 */
import { execFileSync, spawn } from 'node:child_process';
import { openSync } from 'node:fs';
import { mkdir, writeFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import os from 'node:os';

interface Sample {
  arm: 'tracing-off' | 'tracing-on';
  round: number;
  throughput: number;
  p50: number;
  p95: number;
  freeMemoryGib: number;
}

function argValue(name: string, fallback: string): string {
  const flag = `--${name}=`;
  const found = process.argv.find((argument) => argument.startsWith(flag));
  return found ? found.slice(flag.length) : fallback;
}

const ROUNDS = Number(argValue('rounds', '5'));
const CONCURRENCY = argValue('concurrency', '10');
const DURATION = argValue('duration', '8');

const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

async function waitHealthy(url: string, timeoutMs = 90_000): Promise<boolean> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const response = await fetch(url, { signal: AbortSignal.timeout(3_000) });
      if (response.ok) return true;
    } catch {
      /* retry */
    }
    await sleep(2_000);
  }
  return false;
}

function stopServices(): void {
  // Only kill the supervisor's children, never every node.exe: this script runs
  // under node, so `taskkill /IM node.exe` would terminate the benchmark itself
  // (which is exactly what happened on the first attempt - it exited silently
  // with code 1 right after the first stop).
  const netstat = execFileSync('netstat', ['-ano', '-p', 'tcp'], { encoding: 'utf8' });
  const ports = ['18080', '18081', '18082', '18091', '18092', '18093'];
  const pids = new Set<string>();
  for (const line of netstat.split('\n')) {
    if (!line.includes('LISTENING')) continue;
    if (!ports.some((port) => line.includes(`:${port} `))) continue;
    const pid = line.trim().split(/\s+/).pop();
    if (pid) pids.add(pid);
  }
  for (const pid of pids) {
    try {
      execFileSync('taskkill', ['/PID', pid, '/F'], { stdio: 'ignore' });
    } catch {
      /* already gone */
    }
  }
}

async function startServices(tracing: boolean): Promise<void> {
  const log = openSync('artifacts/logs/supervisor-ab.log', 'a');
  // No `shell: true`: passing args through a shell concatenates them unescaped
  // (Node DEP0190) and would also break paths containing spaces. `npx.cmd` is the
  // Windows launcher; on POSIX `npx` is directly executable.
  // .cmd shims cannot be spawned directly on Windows; shell: true is required
  // for that one call, and the argument list is a fixed literal so there is no
  // injection surface. The benchmark subprocess below uses execFileSync with
  // npx.cmd, which handles the shim itself.
  const child = spawn('npx', ['tsx', 'scripts/start-local.ts'], {
    env: {
      ...process.env,
      OTEL_ENABLED: tracing ? 'true' : 'false',
      OTEL_EXPORTER_OTLP_ENDPOINT: tracing ? 'http://localhost:14318' : 'http://localhost:14318',
    },
    stdio: ['ignore', log, log],
    detached: true,
    shell: true,
  });
  child.unref();
  const ready = await waitHealthy('http://localhost:18080/ready');
  if (!ready) throw new Error(`stack did not become ready (tracing=${String(tracing)})`);
  // Let the process settle: JIT warm-up and connection pool fill. Without this the
  // first sample of each arm measures start-up, not steady state.
  await sleep(8_000);
}

function runLoad(): { throughput: number; p50: number; p95: number } {
  // Invoke tsx's CLI through the current Node binary rather than the `npx` shim:
  // on Windows `npx.cmd` cannot be spawned without a shell, and routing through a
  // shell concatenates arguments unescaped (Node DEP0190). Resolving the tsx entry
  // point keeps the call injection-free and platform-independent.
  const tsxCli = createRequire(import.meta.url).resolve('tsx/cli');
  const output = execFileSync(
    process.execPath,
    [tsxCli, 'tests/load/load-test.ts', `--concurrency=${CONCURRENCY}`, `--duration=${DURATION}`, '--target=gateway-health'],
    { encoding: 'utf8' },
  );
  const number = (label: string): number => {
    const match = new RegExp(`${label}\\s*:\\s*([\\d.]+)`).exec(output);
    return match ? Number(match[1]) : 0;
  };
  return { throughput: number('throughput'), p50: number('latency p50'), p95: number('latency p95') };
}

function freeMemoryGib(): number {
  return Number((os.freemem() / 1024 ** 3).toFixed(2));
}

function median(values: number[]): number {
  const sorted = [...values].sort((a, b) => a - b);
  const middle = Math.floor(sorted.length / 2);
  return sorted.length % 2 === 0 ? (sorted[middle - 1]! + sorted[middle]!) / 2 : sorted[middle]!;
}

async function main(): Promise<void> {
  console.log(`A/B interleaved: ${ROUNDS} rounds per arm, concurrency=${CONCURRENCY}, duration=${DURATION}s\n`);
  await mkdir('artifacts/reports', { recursive: true });

  const samples: Sample[] = [];
  let tracing = false;

  // Alternate the arm every round so host drift is spread across both.
  for (let round = 1; round <= ROUNDS; round += 1) {
    for (const arm of [false, true]) {
      stopServices();
      await sleep(4_000);
      await startServices(arm);
      const memory = freeMemoryGib();
      const result = runLoad();
      const label = arm ? 'tracing-on' : 'tracing-off';
      samples.push({ arm: label, round, ...result, freeMemoryGib: memory });
      console.log(
        `  round ${round} ${label.padEnd(11)} throughput=${String(result.throughput).padStart(8)} req/s ` +
          `p50=${result.p50}ms p95=${result.p95}ms free=${memory}GiB`,
      );
      tracing = arm;
    }
  }
  void tracing;

  stopServices();
  await sleep(2_000);
  await startServices(false);

  const off = samples.filter((sample) => sample.arm === 'tracing-off').map((sample) => sample.throughput);
  const on = samples.filter((sample) => sample.arm === 'tracing-on').map((sample) => sample.throughput);
  const offMedian = median(off);
  const onMedian = median(on);

  console.log('\n--- summary ---');
  console.log(`tracing off: median ${offMedian.toFixed(0)} req/s  [${off.join(', ')}]`);
  console.log(`tracing on : median ${onMedian.toFixed(0)} req/s  [${on.join(', ')}]`);
  console.log(`overlap    : off min ${Math.min(...off).toFixed(0)} vs on max ${Math.max(...on).toFixed(0)}`);

  const separated = Math.min(...off) > Math.max(...on);
  console.log(
    separated
      ? `\nCONCLUSION: the ranges do not overlap; tracing costs roughly ${(offMedian / onMedian).toFixed(1)}x throughput here.`
      : '\nCONCLUSION: the ranges overlap, so this host cannot attribute the difference to tracing.',
  );

  await writeFile(
    'artifacts/reports/AB_TRACING.json',
    JSON.stringify({ rounds: ROUNDS, concurrency: CONCURRENCY, durationSeconds: DURATION, samples, offMedian, onMedian, separated }, null, 2),
  );
  console.log('report: artifacts/reports/AB_TRACING.json');
}

main().catch((error: unknown) => {
  console.error('A/B benchmark failed', error);
  process.exit(1);
});

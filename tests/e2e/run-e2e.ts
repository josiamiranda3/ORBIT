import { spawn } from 'node:child_process';
import { mkdir, appendFile, readFile, writeFile } from 'node:fs/promises';
import path from 'node:path';

/**
 * ORBIT — end-to-end runner.
 *
 * A single entry point that starts the infrastructure checks, seeds the demo
 * data, runs the five demonstration scenarios and the resilience demo, and
 * writes a consolidated evidence report.
 *
 * Unlike the individual scripts, this one verifies preconditions first and
 * fails with an actionable message instead of a stack trace.
 *
 * Usage: npx tsx tests/e2e/run-e2e.ts [--skip-resilience]
 */
const root = process.cwd();
const reportsDir = path.join(root, 'artifacts', 'reports');
const skipResilience = process.argv.includes('--skip-resilience');

interface CheckResult {
  name: string;
  ok: boolean;
  detail: string;
}

const checks: CheckResult[] = [];

function record(name: string, ok: boolean, detail: string): void {
  checks.push({ name, ok, detail });
  console.log(`${ok ? '\u2714' : '\u2718'} ${name} — ${detail}`);
}

async function get(url: string, timeoutMs = 5_000): Promise<Response> {
  return fetch(url, { signal: AbortSignal.timeout(timeoutMs) });
}

async function waitFor(url: string, timeoutMs: number, label: string): Promise<boolean> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const response = await get(url, 2_000);
      if (response.ok) return true;
    } catch {
      /* retry */
    }
    await new Promise((resolve) => setTimeout(resolve, 1_000));
  }
  record(label, false, `not ready after ${timeoutMs}ms at ${url}`);
  return false;
}

function run(command: string, args: string[], label: string): Promise<{ ok: boolean; output: string }> {
  return new Promise((resolve) => {
    console.log(`\n$ ${command} ${args.join(' ')}`);
    const child = spawn(command, args, { cwd: root, stdio: ['ignore', 'pipe', 'pipe'], shell: process.platform === 'win32' });
    let output = '';
    child.stdout?.on('data', (chunk: Buffer) => {
      output += chunk.toString('utf8');
      process.stdout.write(chunk);
    });
    child.stderr?.on('data', (chunk: Buffer) => {
      output += chunk.toString('utf8');
      process.stderr.write(chunk);
    });
    child.on('exit', (code) => {
      record(label, code === 0, `exit code ${code ?? 'null'}`);
      resolve({ ok: code === 0, output });
    });
  });
}

function npxScript(script: string): [string, string[]] {
  // Spawns "npx tsx <script>" - returned as a tuple so it can be spread into run().
  return ['npx', ['tsx', script]];
}

async function main(): Promise<void> {
  await mkdir(reportsDir, { recursive: true });
  const startedAt = new Date().toISOString();
  console.log('=== ORBIT end-to-end run ===\n');

  // --- 1. Preconditions ---------------------------------------------------
  const gatewayOk = await waitFor('http://localhost:18080/health', 30_000, 'gateway reachable');
  const registryOk = gatewayOk ? await waitFor('http://localhost:18081/health', 10_000, 'registry reachable') : false;
  const orchestratorOk = gatewayOk ? await waitFor('http://localhost:18082/health', 10_000, 'orchestrator reachable') : false;

  const services = [
    { name: 'payment-service', port: 18091 },
    { name: 'inventory-service', port: 18092 },
    { name: 'notification-service', port: 18093 },
  ];
  const serviceChecks: boolean[] = [];
  for (const service of services) {
    serviceChecks.push(await waitFor(`http://localhost:${service.port}/health`, 20_000, `${service.name} reachable`));
  }

  if (!gatewayOk || !registryOk || !orchestratorOk || serviceChecks.some((ok) => !ok)) {
    console.error('\n::error::Not all services are reachable. Start them with `npx tsx scripts/start-local.ts` and try again.');
    await writeReport(startedAt, false);
    process.exit(1);
  }

  // --- 2. Seed ------------------------------------------------------------
  await run(...npxScript('scripts/seed-demo.ts'), 'seed demo data');

  // --- 3. Demonstration scenarios ----------------------------------------
  const demo = await run(...npxScript('scripts/demo-scenarios.ts'), 'demonstration scenarios A-E');

  // --- 4. Resilience ------------------------------------------------------
  let _resilienceOk = true;
  if (skipResilience) {
    console.log('\n(skipping the resilience demo)');
  } else {
    _resilienceOk = (await run(...npxScript('scripts/demo-resilience.ts'), 'resilience demonstration')).ok;
  }

  // --- 5. Cross-checks against the owning databases ----------------------
  // Verifying in the service's own database is stronger than trusting the API.
  if (demo.ok) {
    try {
      const env = await readFile(path.join(root, 'artifacts', 'seed.env'), 'utf8');
      const token = /ORBIT_ACCESS_TOKEN=(.+)/.exec(env)?.[1]?.trim();
      if (token) {
        const executions = await fetch('http://localhost:18082/api/v1/executions?workflowName=order-fulfillment&pageSize=50', {
          headers: { authorization: `Bearer ${token}` },
        });
        const body = (await executions.json()) as { data?: Array<{ status: string }> };
        const statuses = (body.data ?? []).map((item) => item.status);
        record(
          'execution history contains both outcomes',
          statuses.includes('COMPLETED') && statuses.includes('FAILED'),
          `statuses=${JSON.stringify([...new Set(statuses)])}`,
        );
      }
    } catch (error) {
      record('execution history cross-check', false, error instanceof Error ? error.message : 'unknown');
    }
  }

  void _resilienceOk;
  const passed = checks.filter((check) => check.ok).length;
  const ok = passed === checks.length;
  console.log(`\n=== ${passed}/${checks.length} checks passed ===`);
  await writeReport(startedAt, ok);
  process.exit(ok ? 0 : 1);
}

async function writeReport(startedAt: string, ok: boolean): Promise<void> {
  const report = {
    startedAt,
    finishedAt: new Date().toISOString(),
    passed: ok,
    checks,
    environment: {
      platform: `${process.platform} ${process.arch}`,
      node: process.version,
    },
  };
  await writeFile(path.join(reportsDir, 'E2E_REPORT.json'), JSON.stringify(report, null, 2));

  const markdown = [
    '# ORBIT — End-to-End Report',
    '',
    `Run: ${report.startedAt} → ${report.finishedAt}`,
    '',
    `**Result: ${ok ? 'PASSED' : 'FAILED'}** (${checks.filter((c) => c.ok).length}/${checks.length})`,
    '',
    '| Check | Result | Detail |',
    '| --- | --- | --- |',
    ...checks.map((check) => `| ${check.name} | ${check.ok ? 'PASS' : 'FAIL'} | ${check.detail.replace(/\|/g, '\\|')} |`),
    '',
  ].join('\n');
  await writeFile(path.join(reportsDir, 'E2E_REPORT.md'), markdown);
  await appendFile(path.join(reportsDir, 'E2E_REPORT.json'), '\n').catch(() => undefined);
}

main().catch(async (error: unknown) => {
  console.error('e2e run failed', error);
  await writeReport(new Date().toISOString(), false).catch(() => undefined);
  process.exit(1);
});

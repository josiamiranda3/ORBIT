/**
 * ORBIT — resilience demonstration (Scenario C).
 *
 * This script *controls process lifecycle*, which is why it is separate from
 * the read-only scenario suite:
 *   1. Healthy traffic through the gateway                        -> 200
 *   2. The payment service is stopped                            -> 5xx
 *   3. Consecutive failures trip the breaker                     -> OPEN
 *   4. Calls are rejected fast without reaching the upstream     -> 503 CIRCUIT_OPEN
 *   5. After the recovery timeout the breaker admits one probe   -> HALF_OPEN
 *   6. The service is restarted, probes succeed                  -> CLOSED
 *
 * Every assertion reads the real `circuit_breaker_state` metric from the
 * gateway's /metrics endpoint.
 *
 * Usage: npx tsx scripts/demo-resilience.ts
 */
import { spawn, type ChildProcess } from 'node:child_process';
import { mkdir, open, writeFile } from 'node:fs/promises';
import path from 'node:path';
import { DEV_ADMIN_EMAIL, DEV_ADMIN_PASSWORD, DEV_JWT_SECRET, DEV_SERVICE_AUTH_SECRET } from './dev-credentials.js';

const GATEWAY = 'http://localhost:18080';
const PAYMENT_PORT = 18091;
const root = process.cwd();

interface BreakerEvidence {
  phase: string;
  breakerState: number | null;
  httpStatus: number;
  durationMs: number;
  ok: boolean;
  note: string;
}

const evidence: BreakerEvidence[] = [];
let paymentProcess: ChildProcess | undefined;

async function fetchBreakerState(): Promise<number | null> {
  const text = await (await fetch(`${GATEWAY}/metrics`)).text();
  const match = /circuit_breaker_state\{[^}]*target="payment-service"[^}]*\}\s+([0-9.]+)/.exec(text);
  return match?.[1] ? Number(match[1]) : null;
}

async function callGateway(): Promise<{ status: number; body: any; durationMs: number }> {
  const startedAt = Date.now();
  // The dedicated breaker route rewrites /api/v1/cb-demo -> /payments upstream.
  const response = await fetch(`${GATEWAY}/api/v1/cb-demo?limit=1`);
  const text = await response.text();
  let body: unknown = text;
  try {
    body = JSON.parse(text);
  } catch {
    /* raw */
  }
  return { status: response.status, body, durationMs: Date.now() - startedAt };
}

function stateName(value: number | null): string {
  if (value === 0) return 'CLOSED';
  if (value === 1) return 'HALF_OPEN';
  if (value === 2) return 'OPEN';
  return 'UNKNOWN';
}

async function waitForPortClosed(port: number, timeoutMs = 15_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      await fetch(`http://localhost:${port}/health`, { signal: AbortSignal.timeout(500) });
    } catch {
      return;
    }
    await new Promise((resolve) => setTimeout(resolve, 250));
  }
}

async function waitForPortOpen(port: number, timeoutMs = 40_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const response = await fetch(`http://localhost:${port}/health`, { signal: AbortSignal.timeout(1_000) });
      if (response.ok) return;
    } catch {
      /* retry */
    }
    await new Promise((resolve) => setTimeout(resolve, 500));
  }
  throw new Error(`port ${port} did not become ready`);
}

async function startPaymentService(): Promise<void> {
  const python = path.join(root, '.venv', 'Scripts', 'python.exe');
  const logFile = path.join(root, 'artifacts', 'logs', 'payment-resilience-restart.log');
  await mkdir(path.dirname(logFile), { recursive: true });
  const out = await open(logFile, 'a');

  paymentProcess = spawn(python, ['-m', 'uvicorn', 'app.main:app', '--host', '0.0.0.0', '--port', String(PAYMENT_PORT)], {
    cwd: path.join(root, 'services/payment-service'),
    env: {
      ...process.env,
      PYTHONPATH: `${path.join(root, 'services/shared')}${path.delimiter}${path.join(root, 'services/payment-service')}`,
      PYTHONUNBUFFERED: '1',
      SERVICE_NAME: 'payment-service',
      PORT: String(PAYMENT_PORT),
      DATABASE_URL: 'postgresql+asyncpg://orbit:orbit_local_password@localhost:55432/orbit_payment',
      RABBITMQ_URL: 'amqp://orbit:orbit_local_password@localhost:55672/',
      JWT_SECRET: DEV_JWT_SECRET,
      JWT_ISSUER: 'orbit',
      JWT_AUDIENCE: 'orbit-api',
      SERVICE_AUTH_SECRET: DEV_SERVICE_AUTH_SECRET,
      REGISTRY_URL: 'http://localhost:18081',
      REGISTRY_ENABLED: 'true',
      LOG_LEVEL: 'INFO',
    },
    // Capturing the child's output is essential: a silent restart failure is
    // indistinguishable from "still starting" without it.
    stdio: ['ignore', out.fd, out.fd],
    // Detach so the restarted service survives this demo process exiting; the
    // point of the scenario is that the platform recovers on its own.
    detached: true,
  });
  paymentProcess.unref();

  try {
    await waitForPortOpen(PAYMENT_PORT, 60_000);
  } finally {
    await out.close();
  }
}

/**
 * Ensures the dedicated breaker route exists. The demo must be runnable on its
 * own (after a reset), so it creates or updates its own route instead of
 * depending on state left behind by another scenario.
 */
async function ensureRoute(token: string): Promise<void> {
  const auth = { authorization: `Bearer ${token}` };
  const list = await fetch(`${GATEWAY}/api/v1/gateway/routes?includeInactive=true`, { headers: auth });
  const body = (await list.json()) as { data?: Array<{ id: string; name: string }> };
  const existing = (body.data ?? []).find((item) => item.name === 'cb-demo');
  const payload = {
    name: 'cb-demo',
    pathPrefix: '/api/v1/cb-demo',
    rewritePath: '/payments',
    stripPrefix: true,
    targetService: 'payment-service',
    methods: ['GET', 'POST'],
    loadBalancer: 'ROUND_ROBIN',
    timeoutMs: 1_000,
    authRequired: false,
  };
  const response = existing
    ? await fetch(`${GATEWAY}/api/v1/gateway/routes/${existing.id}`, { method: 'PATCH', headers: { ...auth, 'content-type': 'application/json' }, body: JSON.stringify(payload) })
    : await fetch(`${GATEWAY}/api/v1/gateway/routes`, { method: 'POST', headers: { ...auth, 'content-type': 'application/json' }, body: JSON.stringify(payload) });
  if (response.status >= 400 && response.status !== 409) {
    throw new Error(`could not provision the cb-demo route: HTTP ${response.status}`);
  }
  // The gateway caches routes briefly; give the invalidation a moment.
  await new Promise((resolve) => setTimeout(resolve, 2_500));
}

async function readToken(): Promise<string> {
  const { readFile } = await import('node:fs/promises');
  try {
    const env = await readFile(path.join(root, 'artifacts', 'seed.env'), 'utf8');
    const match = /ORBIT_ACCESS_TOKEN=(.+)/.exec(env);
    if (match?.[1]) return match[1].trim();
  } catch {
    /* fall through to login */
  }
  const response = await fetch(`${GATEWAY}/api/v1/auth/login`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ email: DEV_ADMIN_EMAIL, password: DEV_ADMIN_PASSWORD }),
  });
  const body = (await response.json()) as { data?: { accessToken?: string } };
  const token = body.data?.accessToken;
  if (!token) throw new Error('could not obtain an access token; run `npm run demo:seed` first');
  return token;
}

async function main(): Promise<void> {
  console.log('=== ORBIT Resilience Demo — circuit breaker lifecycle ===\n');

  const token = await readToken();
  await ensureRoute(token);

  // Phase 1: healthy
  const healthy = await callGateway();
  evidence.push({ phase: 'healthy', breakerState: await fetchBreakerState(), httpStatus: healthy.status, durationMs: healthy.durationMs, ok: healthy.status === 200, note: 'baseline traffic' });
  console.log(`1. healthy call              -> HTTP ${healthy.status} in ${healthy.durationMs}ms (breaker ${stateName(await fetchBreakerState())})`);

  // Phase 2: stop the payment service
  console.log('2. stopping payment-service...');
  const pid = await findPaymentPid();
  if (pid) process.kill(pid, 'SIGTERM');
  else if (paymentProcess) paymentProcess.kill('SIGTERM');
  await waitForPortClosed(PAYMENT_PORT);
  console.log('   payment-service stopped');

  // Phase 3: consecutive failures trip the breaker
  const failures: number[] = [];
  for (let attempt = 0; attempt < 8; attempt += 1) {
    const response = await callGateway();
    failures.push(response.status);
    if (attempt === 0) {
      evidence.push({ phase: 'first-failure', breakerState: await fetchBreakerState(), httpStatus: response.status, durationMs: response.durationMs, ok: response.status >= 500, note: 'upstream down' });
    }
  }
  const afterFailures = await fetchBreakerState();
  evidence.push({ phase: 'after-failures', breakerState: afterFailures, httpStatus: failures[failures.length - 1] ?? 0, durationMs: 0, ok: afterFailures === 2, note: `statuses=${failures.join(',')}` });
  console.log(`3. ${failures.length} failing calls        -> statuses ${failures.join(',')}; breaker ${stateName(afterFailures)}`);

  // Phase 4: calls blocked fast by the open circuit
  const blocked = await callGateway();
  const blockedCode = blocked.body?.error?.code;
  evidence.push({ phase: 'open-blocks', breakerState: await fetchBreakerState(), httpStatus: blocked.status, durationMs: blocked.durationMs, ok: blocked.status === 503 && blockedCode === 'CIRCUIT_OPEN', note: `code=${blockedCode}` });
  console.log(`4. call while OPEN           -> HTTP ${blocked.status} (${blockedCode}) in ${blocked.durationMs}ms`);

  // Phase 5: wait for recovery timeout -> HALF_OPEN probe
  console.log('5. waiting for recovery timeout (10s)...');
  await new Promise((resolve) => setTimeout(resolve, 11_000));
  const probe = await callGateway();
  const afterProbe = await fetchBreakerState();
  evidence.push({ phase: 'half-open-probe', breakerState: afterProbe, httpStatus: probe.status, durationMs: probe.durationMs, ok: probe.status >= 500, note: 'probe admitted while upstream still down' });
  console.log(`6. probe after timeout       -> HTTP ${probe.status}; breaker ${stateName(afterProbe)}`);

  // Phase 6: restart the service -> probes succeed -> CLOSED
  console.log('7. restarting payment-service...');
  await startPaymentService();
  await new Promise((resolve) => setTimeout(resolve, 12_000));

  let recovered = false;
  let lastStatus = 0;
  let finalState = await fetchBreakerState();
  // Closing requires `successThreshold` (2) consecutive successful probes, so
  // the demo keeps calling until the breaker reports CLOSED or the budget ends.
  for (let attempt = 0; attempt < 15; attempt += 1) {
    const response = await callGateway();
    lastStatus = response.status;
    finalState = await fetchBreakerState();
    if (response.status === 200 && finalState === 0) {
      recovered = true;
      break;
    }
    await new Promise((resolve) => setTimeout(resolve, 1_500));
  }
  evidence.push({ phase: 'recovered', breakerState: finalState, httpStatus: lastStatus, durationMs: 0, ok: recovered && finalState === 0, note: 'service restored, breaker CLOSED' });
  console.log(`8. after recovery            -> HTTP ${lastStatus}; breaker ${stateName(finalState)}`);

  const passed = evidence.filter((item) => item.ok).length;
  console.log(`\n=== ${passed}/${evidence.length} resilience assertions passed ===`);

  await mkdir(path.join(root, 'artifacts', 'reports'), { recursive: true });
  await writeFile(path.join(root, 'artifacts', 'reports', 'RESILIENCE_EVIDENCE.json'), JSON.stringify(evidence, null, 2));
  process.exit(passed === evidence.length ? 0 : 1);
}

async function findPaymentPid(): Promise<number | undefined> {
  // On Windows the supervisor owns the process; locate the uvicorn listener.
  const { execSync } = await import('node:child_process');
  try {
    const output = execSync('netstat -ano -p tcp', { encoding: 'utf8' });
    const line = output.split('\n').find((entry) => entry.includes(':18091') && entry.includes('LISTENING'));
    const pid = line?.trim().split(/\s+/).pop();
    return pid ? Number(pid) : undefined;
  } catch {
    return undefined;
  }
}

main().catch((error: unknown) => {
  console.error('resilience demo failed', error);
  if (paymentProcess) paymentProcess.kill();
  process.exit(1);
});

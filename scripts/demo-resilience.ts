
/**
 * ORBIT — resilience demonstration (Scenario C).
 *
 * Proves the actual circuit-breaker lifecycle:
 * CLOSED -> OPEN -> HALF_OPEN -> CLOSED.
 *
 * Usage: npx tsx scripts/demo-resilience.ts
 */
import { spawn, type ChildProcess } from 'node:child_process';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { existsSync } from 'node:fs';
import { mkdir, open, writeFile } from 'node:fs/promises';
import path from 'node:path';
import process from 'node:process';

import {
  DEV_ADMIN_EMAIL,
  DEV_ADMIN_PASSWORD,
  DEV_JWT_SECRET,
  DEV_SERVICE_AUTH_SECRET,
} from './dev-credentials.js';

const execFileAsync = promisify(execFile);

const GATEWAY = process.env['GATEWAY_URL'] ?? 'http://localhost:18080';
const PAYMENT_PORT = 18091;
const root = process.cwd();

const jwtSecret = process.env['JWT_SECRET'] ?? DEV_JWT_SECRET;
const serviceAuthSecret =
  process.env['SERVICE_AUTH_SECRET'] ?? DEV_SERVICE_AUTH_SECRET;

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

async function sleep(milliseconds: number): Promise<void> {
  await new Promise((resolve) => setTimeout(resolve, milliseconds));
}

async function fetchBreakerState(): Promise<number | null> {
  const response = await fetch(`${GATEWAY}/metrics`, {
    signal: AbortSignal.timeout(5000),
  });

  if (!response.ok) {
    throw new Error(`Gateway metrics returned HTTP ${response.status}`);
  }

  const metrics = await response.text();
  const match =
    /circuit_breaker_state\{[^}]*target="payment-service"[^}]*\}\s+([0-9.]+)/.exec(metrics);

  return match?.[1] ? Number(match[1]) : null;
}

async function callGateway(): Promise<{
  status: number;
  body: any;
  durationMs: number;
}> {
  const startedAt = Date.now();

  const response = await fetch(
    `${GATEWAY}/api/v1/cb-demo?limit=1`,
    { signal: AbortSignal.timeout(10_000) },
  );

  const text = await response.text();

  let body: any = text;
  try {
    body = JSON.parse(text);
  } catch {
    // Keep raw response.
  }

  return {
    status: response.status,
    body,
    durationMs: Date.now() - startedAt,
  };
}

function stateName(value: number | null): string {
  if (value === 0) return 'CLOSED';
  if (value === 1) return 'HALF_OPEN';
  if (value === 2) return 'OPEN';
  return 'UNKNOWN';
}

async function waitForPortClosed(
  port: number,
  timeoutMs = 15_000,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;

  while (Date.now() < deadline) {
    try {
      await fetch(`http://127.0.0.1:${port}/health`, {
        signal: AbortSignal.timeout(500),
      });
    } catch {
      return;
    }

    await sleep(250);
  }

  throw new Error(`Port ${port} remained open after ${timeoutMs}ms`);
}

async function waitForPortOpen(
  port: number,
  timeoutMs = 60_000,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;

  while (Date.now() < deadline) {
    try {
      const response = await fetch(
        `http://127.0.0.1:${port}/health`,
        { signal: AbortSignal.timeout(1000) },
      );

      if (response.ok) return;
    } catch {
      // Retry.
    }

    await sleep(500);
  }

  throw new Error(`Payment service did not become ready on port ${port}`);
}

/**
 * Finds the process listening on the payment port.
 *
 * Linux: fuser, then lsof.
 * Windows: netstat.
 *
 * The function deliberately fails if it cannot identify the process:
 * continuing without stopping the actual service would invalidate the demo.
 */
async function findPaymentPid(): Promise<number> {
  if (process.platform === 'win32') {
    const { stdout } = await execFileAsync('netstat', ['-ano', '-p', 'tcp']);
    const line = stdout
      .split(/\r?\n/)
      .find((entry) =>
        entry.includes(`:${PAYMENT_PORT}`) &&
        entry.includes('LISTENING'),
      );

    const pidText = line?.trim().split(/\s+/).pop();
    const pid = pidText ? Number(pidText) : NaN;

    if (Number.isInteger(pid) && pid > 0) return pid;
  } else {
    try {
      const { stdout } = await execFileAsync(
        'fuser',
        ['-n', 'tcp', String(PAYMENT_PORT)],
      );

      const pid = Number(stdout.trim().split(/\s+/)[0]);
      if (Number.isInteger(pid) && pid > 0) return pid;
    } catch {
      // Try lsof.
    }

    try {
      const { stdout } = await execFileAsync(
        'lsof',
        ['-ti', `tcp:${PAYMENT_PORT}`],
      );

      const pid = Number(stdout.trim().split(/\s+/)[0]);
      if (Number.isInteger(pid) && pid > 0) return pid;
    } catch {
      // No listener found.
    }
  }

  throw new Error(
    `Could not identify the process listening on port ${PAYMENT_PORT}. ` +
    'Install psmisc (fuser) or lsof on Linux and retry.',
  );
}

async function stopPaymentService(): Promise<void> {
  const pid = await findPaymentPid();

  console.log(`[resilience] stopping payment process PID ${pid}`);

  process.kill(pid, 'SIGTERM');

  await waitForPortClosed(PAYMENT_PORT);
}

function resolvePython(): {
  executable: string;
  prefixArgs: string[];
} {
  const configured = process.env['ORBIT_PYTHON'];

  if (configured) {
    return { executable: configured, prefixArgs: [] };
  }

  const windowsPython = path.join(root, '.venv', 'Scripts', 'python.exe');
  const unixPython = path.join(root, '.venv', 'bin', 'python');

  const virtualenvPython =
    process.platform === 'win32' ? windowsPython : unixPython;

  if (existsSync(virtualenvPython)) {
    return { executable: virtualenvPython, prefixArgs: [] };
  }

  if (process.platform === 'win32') {
    return { executable: 'py', prefixArgs: ['-3'] };
  }

  return { executable: 'python3', prefixArgs: [] };
}

async function startPaymentService(): Promise<void> {
  const { executable, prefixArgs } = resolvePython();

  const serviceCwd = path.join(root, 'services/payment-service');
  const logFile = path.join(
    root,
    'artifacts/logs/payment-resilience-restart.log',
  );

  await mkdir(path.dirname(logFile), { recursive: true });

  const out = await open(logFile, 'a');

  const env: NodeJS.ProcessEnv = {
    ...process.env,

    PYTHONPATH: [
      path.join(root, 'services/shared'),
      serviceCwd,
      process.env['PYTHONPATH'] ?? '',
    ].filter(Boolean).join(path.delimiter),

    PYTHONUNBUFFERED: '1',

    SERVICE_NAME: 'payment-service',
    INSTANCE_ID: 'payment-resilience-restart',
    PORT: String(PAYMENT_PORT),

    DATABASE_URL:
      process.env['DATABASE_URL'] ??
      'postgresql+asyncpg://orbit:orbit_local_password@localhost:55432/orbit_payment',

    RABBITMQ_URL:
      process.env['RABBITMQ_URL'] ??
      'amqp://orbit:orbit_local_password@localhost:55672/',

    JWT_SECRET: jwtSecret,
    JWT_ISSUER: process.env['JWT_ISSUER'] ?? 'orbit',
    JWT_AUDIENCE: process.env['JWT_AUDIENCE'] ?? 'orbit-api',

    SERVICE_AUTH_SECRET: serviceAuthSecret,

    REGISTRY_URL:
      process.env['REGISTRY_URL'] ?? 'http://localhost:18081',

    REGISTRY_ENABLED: 'true',
    REGISTRY_HEARTBEAT_SECONDS: '10',
    REGISTRY_TTL_SECONDS: '45',

    OTEL_ENABLED: process.env['OTEL_ENABLED'] ?? 'false',
    OTEL_ENDPOINT:
      process.env['OTEL_EXPORTER_OTLP_ENDPOINT'] ??
      'http://localhost:4318',

    ENVIRONMENT: process.env['ENVIRONMENT'] ?? 'development',
    LOG_LEVEL: 'INFO',
  };

  paymentProcess = spawn(
    executable,
    [
      ...prefixArgs,
      '-m',
      'uvicorn',
      'app.main:app',
      '--host',
      '0.0.0.0',
      '--port',
      String(PAYMENT_PORT),
    ],
    {
      cwd: serviceCwd,
      env,
      stdio: ['ignore', out.fd, out.fd],
      windowsHide: true,
      detached: process.platform !== 'win32',
    },
  );

  paymentProcess.on('error', (error) => {
    console.error(
      `[resilience] payment restart failed: ${error.message}`,
    );
  });

  const childPid = paymentProcess.pid;

  if (process.platform !== 'win32') {
    paymentProcess.unref();
  }

  await out.close();

  if (!childPid) {
    throw new Error('Python process did not return a PID');
  }

  console.log(
    `[resilience] payment-service restart spawned PID ${childPid}`,
  );

  await waitForPortOpen(PAYMENT_PORT);
}

async function ensureRoute(token: string): Promise<void> {
  const auth = { authorization: `Bearer ${token}` };

  const list = await fetch(
    `${GATEWAY}/api/v1/gateway/routes?includeInactive=true`,
    { headers: auth },
  );

  if (!list.ok) {
    throw new Error(`Could not list gateway routes: HTTP ${list.status}`);
  }

  const body = await list.json() as {
    data?: Array<{ id: string; name: string }>;
  };

  const existing = (body.data ?? []).find(
    (item) => item.name === 'cb-demo',
  );

  const payload = {
    name: 'cb-demo',
    pathPrefix: '/api/v1/cb-demo',
    rewritePath: '/payments',
    stripPrefix: true,
    targetService: 'payment-service',
    methods: ['GET', 'POST'],
    loadBalancer: 'ROUND_ROBIN',
    timeoutMs: 1000,
    authRequired: false,
  };

  const response = existing
    ? await fetch(
        `${GATEWAY}/api/v1/gateway/routes/${existing.id}`,
        {
          method: 'PATCH',
          headers: {
            ...auth,
            'content-type': 'application/json',
          },
          body: JSON.stringify(payload),
        },
      )
    : await fetch(`${GATEWAY}/api/v1/gateway/routes`, {
        method: 'POST',
        headers: {
          ...auth,
          'content-type': 'application/json',
        },
        body: JSON.stringify(payload),
      });

  if (!response.ok) {
    throw new Error(
      `Could not provision cb-demo route: HTTP ${response.status} ` +
      `${await response.text()}`,
    );
  }

  await sleep(2500);
}

async function readToken(): Promise<string> {
  const { readFile } = await import('node:fs/promises');

  try {
    const env = await readFile(
      path.join(root, 'artifacts/seed.env'),
      'utf8',
    );

    const match = /ORBIT_ACCESS_TOKEN=(.+)/.exec(env);
    if (match?.[1]) return match[1].trim();
  } catch {
    // Fall through to login.
  }

  const response = await fetch(`${GATEWAY}/api/v1/auth/login`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({
      email: process.env['BOOTSTRAP_ADMIN_EMAIL'] ?? DEV_ADMIN_EMAIL,
      password: process.env['BOOTSTRAP_ADMIN_PASSWORD'] ?? DEV_ADMIN_PASSWORD,
    }),
  });

  if (!response.ok) {
    throw new Error(`Admin login failed: HTTP ${response.status}`);
  }

  const body = await response.json() as {
    data?: { accessToken?: string };
  };

  const token = body.data?.accessToken;

  if (!token) {
    throw new Error(
      'Could not obtain access token. Run npm run demo:seed first.',
    );
  }

  return token;
}

async function main(): Promise<void> {
  console.log('=== ORBIT Resilience Demo — circuit breaker lifecycle ===\n');

  const token = await readToken();
  await ensureRoute(token);

  // Phase 1: healthy baseline.
  const healthy = await callGateway();
  const initialState = await fetchBreakerState();

  evidence.push({
    phase: 'healthy',
    breakerState: initialState,
    httpStatus: healthy.status,
    durationMs: healthy.durationMs,
    ok: healthy.status === 200 && initialState === 0,
    note: 'baseline traffic; breaker must be CLOSED',
  });

  console.log(
    `1. healthy call -> HTTP ${healthy.status}; breaker ${stateName(initialState)}`,
  );

  if (healthy.status !== 200 || initialState !== 0) {
    throw new Error(
      'Baseline failed: payment route must return HTTP 200 with breaker CLOSED.',
    );
  }

  // Phase 2: stop the real payment listener.
  console.log('2. stopping payment-service...');
  await stopPaymentService();
  console.log('   payment-service stopped');

  // Phase 3: generate failures until the breaker opens.
  const failures: number[] = [];

  for (let attempt = 0; attempt < 8; attempt += 1) {
    const response = await callGateway();
    failures.push(response.status);

    if (attempt === 0) {
      evidence.push({
        phase: 'first-failure',
        breakerState: await fetchBreakerState(),
        httpStatus: response.status,
        durationMs: response.durationMs,
        ok: response.status >= 500,
        note: 'upstream is unavailable',
      });
    }

    const state = await fetchBreakerState();
    if (state === 2) break;
  }

  const afterFailures = await fetchBreakerState();

  evidence.push({
    phase: 'after-failures',
    breakerState: afterFailures,
    httpStatus: failures.at(-1) ?? 0,
    durationMs: 0,
    ok: afterFailures === 2,
    note: `statuses=${failures.join(',')}`,
  });

  console.log(
    `3. failures -> ${failures.join(',')}; breaker ${stateName(afterFailures)}`,
  );

  if (afterFailures !== 2) {
    throw new Error('Circuit breaker did not transition to OPEN.');
  }

  // Phase 4: verify fast rejection while OPEN.
  const blocked = await callGateway();
  const blockedCode = blocked.body?.error?.code;

  evidence.push({
    phase: 'open-blocks',
    breakerState: await fetchBreakerState(),
    httpStatus: blocked.status,
    durationMs: blocked.durationMs,
    ok: blocked.status === 503 && blockedCode === 'CIRCUIT_OPEN',
    note: `code=${blockedCode}`,
  });

  console.log(
    `4. OPEN request -> HTTP ${blocked.status} (${blockedCode})`,
  );

  // Phase 5: wait for the configured recovery timeout.
  console.log('5. waiting for recovery timeout...');
  await sleep(11_000);

  const probe = await callGateway();
  const afterProbe = await fetchBreakerState();

  evidence.push({
    phase: 'half-open-probe',
    breakerState: afterProbe,
    httpStatus: probe.status,
    durationMs: probe.durationMs,
    ok: afterProbe === 1 && probe.status >= 500,
    note: 'probe admitted while upstream remains unavailable',
  });

  console.log(
    `6. recovery probe -> HTTP ${probe.status}; breaker ${stateName(afterProbe)}`,
  );

  // Phase 6: restart payment and require successful recovery.
  console.log('7. restarting payment-service...');
  await startPaymentService();

  let recovered = false;
  let lastStatus = 0;
  let finalState = await fetchBreakerState();

  for (let attempt = 0; attempt < 20; attempt += 1) {
    const response = await callGateway();
    lastStatus = response.status;
    finalState = await fetchBreakerState();

    if (response.status === 200 && finalState === 0) {
      recovered = true;
      break;
    }

    await sleep(1500);
  }

  evidence.push({
    phase: 'recovered',
    breakerState: finalState,
    httpStatus: lastStatus,
    durationMs: 0,
    ok: recovered && finalState === 0,
    note: 'service restored; breaker CLOSED',
  });

  console.log(
    `8. recovery -> HTTP ${lastStatus}; breaker ${stateName(finalState)}`,
  );

  const passed = evidence.filter((item) => item.ok).length;
  const total = evidence.length;

  const reportPath = path.join(
    root,
    'artifacts/reports/RESILIENCE_EVIDENCE.json',
  );

  await mkdir(path.dirname(reportPath), { recursive: true });

  await writeFile(
    reportPath,
    JSON.stringify(
      {
        timestamp: new Date().toISOString(),
        checks: evidence,
        passed,
        total,
      },
      null,
      2,
    ),
  );

  console.log(`\n=== ${passed}/${total} resilience assertions passed ===`);

  if (passed !== total) {
    process.exitCode = 1;
  }
}

main().catch((error: unknown) => {
  console.error('resilience demo failed:', error);

  if (paymentProcess && paymentProcess.exitCode === null) {
    paymentProcess.kill('SIGTERM');
  }

  process.exitCode = 1;
});

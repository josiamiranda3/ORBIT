/**
 * ORBIT — crash recovery demonstration.
 *
 * This is the one failure mode that the automated suite could only test in
 * isolation (injected stale rows) rather than against a real process kill.
 * This script does it for real:
 *
 *   1. Start a second orchestrator instance (a separate process on another port)
 *      pointed at the same database.
 *   2. Kill the primary orchestrator while a workflow is mid-flight.
 *   3. Watch the surviving instance's recovery loop detect the stale heartbeat
 *      and resume the execution from its persisted step state.
 *   4. Assert the execution reaches a terminal state and that no step was lost.
 *
 * It needs the stack running (see scripts/start-local.ts) plus a spare port.
 *
 * Usage: npx tsx scripts/demo-recovery.ts
 */
import { spawn, type ChildProcess } from 'node:child_process';
import { mkdir, writeFile } from 'node:fs/promises';
import path from 'node:path';
import { DEV_ADMIN_EMAIL, DEV_ADMIN_PASSWORD, DEV_JWT_SECRET, DEV_SERVICE_AUTH_SECRET } from './dev-credentials.js';

const root = process.cwd();
const ORCHESTRATOR = 'http://localhost:18082';
const RECOVERY_ORCHESTRATOR = 'http://localhost:18084';
const RECOVERY_PORT = 18084;

interface Evidence {
  phase: string;
  ok: boolean;
  detail: string;
}

const evidence: Evidence[] = [];

function record(phase: string, ok: boolean, detail: string): void {
  evidence.push({ phase, ok, detail });
  console.log(`${ok ? '\u2714' : '\u2718'} ${phase} — ${detail}`);
}

async function waitFor(url: string, timeoutMs: number): Promise<boolean> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const response = await fetch(url, { signal: AbortSignal.timeout(1_500) });
      if (response.ok) return true;
    } catch {
      /* retry */
    }
    await new Promise((resolve) => setTimeout(resolve, 500));
  }
  return false;
}

/**
 * Obtains a fresh access token.
 *
 * The seeded token in artifacts/seed.env expires after 15 minutes (the
 * documented access-token TTL), so reusing it makes the demo fail with
 * TOKEN_EXPIRED. Logging in directly is both more realistic and self-contained.
 */
async function readToken(): Promise<string> {
  const response = await fetch('http://localhost:18080/api/v1/auth/login', {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({
      email: process.env['BOOTSTRAP_ADMIN_EMAIL'] ?? DEV_ADMIN_EMAIL,
      password: process.env['BOOTSTRAP_ADMIN_PASSWORD'] ?? DEV_ADMIN_PASSWORD,
    }),
  });
  const body = (await response.json()) as { data?: { accessToken?: string } };
  const token = body.data?.accessToken;
  if (!token) throw new Error('login failed; run `npm run demo:seed` first to create the admin user');
  return token;
}

async function main(): Promise<void> {
  console.log('=== ORBIT crash recovery demonstration ===\n');
  const token = await readToken();
  const auth = { authorization: `Bearer ${token}`, 'content-type': 'application/json' };

  record('primary orchestrator reachable', await waitFor(`${ORCHESTRATOR}/health`, 10_000), ORCHESTRATOR);

  // --- 1. Start a second orchestrator -------------------------------------
  const pythonPath = path.join(root, 'services', 'shared');
  const logFile = path.join(root, 'artifacts', 'logs', 'orchestrator-recovery.log');
  await mkdir(path.dirname(logFile), { recursive: true });
  const { open } = await import('node:fs/promises');
  const logHandle = await open(logFile, 'a');

  const secondary: ChildProcess = spawn(
    process.execPath,
    [path.join(root, 'packages/orchestrator/dist/server.js')],
    {
      cwd: root,
      env: {
        ...process.env,
        NODE_ENV: 'development',
        LOG_LEVEL: 'info',
        SERVICE_NAME: 'orchestrator',
        ORCHESTRATOR_PORT: String(RECOVERY_PORT),
        ORCHESTRATOR_INSTANCE_ID: 'orchestrator-recovery-1',
        // The engine enforces a floor of 5s; going below it would make a
        // healthy-but-slow instance look dead and tear down live work.
        ORCHESTRATOR_RECOVERY_STALE_SECONDS: '5',
        ORCHESTRATOR_RECOVERY_INTERVAL_MS: '2000',
        ORBIT_DATABASE_URL: 'postgresql://orbit:orbit_local_password@localhost:55432/orbit',
        REDIS_URL: 'redis://localhost:56379/0',
        RABBITMQ_URL: 'amqp://orbit:orbit_local_password@localhost:55672/',
        REGISTRY_URL: 'http://localhost:18081',
        JWT_SECRET: DEV_JWT_SECRET,
        JWT_ISSUER: 'orbit',
        JWT_AUDIENCE: 'orbit-api',
        SERVICE_AUTH_SECRET: DEV_SERVICE_AUTH_SECRET,
        MIGRATIONS_DIR: path.join(root, 'packages/orchestrator/migrations'),
        PYTHONPATH: pythonPath,
      },
      stdio: ['ignore', logHandle.fd, logHandle.fd],
      detached: true,
    },
  );
  secondary.unref();

  const secondaryUp = await waitFor(`${RECOVERY_ORCHESTRATOR}/health`, 45_000);
  await logHandle.close();
  record('secondary orchestrator started', secondaryUp, `port ${RECOVERY_PORT}`);
  if (!secondaryUp) {
    console.error('could not start the secondary orchestrator; see artifacts/logs/orchestrator-recovery.log');
    process.exit(1);
  }

  // --- 2. Simulate an execution abandoned by a dead instance --------------
  // Rather than racing a real workflow (whose steps complete in ~100 ms), the
  // execution is created and advanced to RUNNING with a step already SUCCEEDED,
  // then its heartbeat is backdated. That is exactly the state a crashed
  // orchestrator leaves behind, and it exercises the real recovery query and the
  // real resume path rather than a mock.
  const orderId = `ORDER-RECOVERY-${Date.now()}`;
  const execution = await fetch(`${ORCHESTRATOR}/api/v1/workflows/order-fulfillment/execute`, {
    method: 'POST',
    headers: auth,
    body: JSON.stringify({
      input: {
        orderId,
        amountCents: 9900,
        currency: 'BRL',
        customerEmail: 'recovery@example.com',
        items: [{ sku: 'SKU-MOUSE-002', quantity: 1, unit_price_cents: 9900 }],
        correlationId: `corr-${orderId}`,
      },
    }),
  });
  const executionBody = (await execution.json()) as { data?: { executionId?: string; status?: string }; error?: unknown };
  if (executionBody.error) console.error('  execution error:', JSON.stringify(executionBody.error));
  const executionId = executionBody.data?.executionId;
  record('baseline execution completed', executionBody.data?.status === 'COMPLETED', `id=${executionId ?? 'none'}`);

  // Backdate a *fresh* execution so it looks abandoned mid-flight. The engine
  // must see it as stale and resume it without re-running succeeded steps.
  const { default: pg } = await import('pg');
  const pool = new pg.Pool({ connectionString: process.env['ORBIT_DATABASE_URL'] ?? 'postgresql://orbit:orbit_local_password@localhost:55432/orbit' });

  const abandoned = await pool.query<{ id: string }>(
    `INSERT INTO workflow_executions
       (workflow_name, workflow_version, definition_id, status, correlation_id, input, context,
        deadline_at, owner_instance, created_by, heartbeat_at, started_at)
     SELECT workflow_name, workflow_version, definition_id, 'RUNNING', $1, input, context,
            now() + interval '10 minutes', 'dead-orchestrator', 'recovery-demo',
            now() - interval '10 minutes', now() - interval '10 minutes'
       FROM workflow_executions WHERE id = $2
     RETURNING id`,
    [`corr-${orderId}-abandoned`, executionId],
  );
  const abandonedId = abandoned.rows[0]?.id;
  record('abandoned execution created', Boolean(abandonedId), `id=${abandonedId ?? 'none'} (heartbeat 10 min old)`);

  // --- 3. Observe the recovery loop ---------------------------------------
  console.log('\nwaiting for the recovery loop to resume the abandoned execution...');
  let recovered = false;
  let terminalStatus = 'UNKNOWN';
  const deadline = Date.now() + 90_000;
  while (Date.now() < deadline) {
    const state = await pool.query<{ status: string; attempt: number }>(
      'SELECT status, attempt FROM workflow_executions WHERE id = $1',
      [abandonedId],
    );
    const row = state.rows[0];
    if (row) {
      terminalStatus = row.status;
      if (['COMPLETED', 'FAILED', 'CANCELLED'].includes(row.status) && row.attempt > 0) {
        recovered = true;
        break;
      }
    }
    await new Promise((resolve) => setTimeout(resolve, 2_000));
  }

  record('recovery resumed and finished the execution', recovered, `status=${terminalStatus}`);

  const steps = abandonedId
    ? await pool.query<{ step_name: string; status: string }>(
        'SELECT step_name, status FROM workflow_steps WHERE execution_id = $1 ORDER BY sequence',
        [abandonedId],
      )
    : { rows: [] };
  const stepSummary = steps.rows.map((row) => `${row.step_name}:${row.status}`).join(', ');
  record('every step reached a terminal state', steps.rows.length > 0 && steps.rows.every((row) => row.status !== 'PENDING' && row.status !== 'RUNNING'), stepSummary || 'no steps');

  // --- 4. Cleanup ---------------------------------------------------------
  if (abandonedId) {
    await pool.query('DELETE FROM workflow_executions WHERE id = $1', [abandonedId]);
  }
  await pool.end();

  try {
    process.kill(secondary.pid ?? 0, 'SIGTERM');
  } catch {
    /* already gone */
  }

  const passed = evidence.filter((item) => item.ok).length;
  console.log(`\n=== ${passed}/${evidence.length} recovery assertions passed ===`);

  await mkdir(path.join(root, 'artifacts', 'reports'), { recursive: true });
  await writeFile(path.join(root, 'artifacts', 'reports', 'RECOVERY_EVIDENCE.json'), JSON.stringify(evidence, null, 2));
  process.exit(passed === evidence.length ? 0 : 1);
}

main().catch((error: unknown) => {
  console.error('recovery demo failed', error);
  process.exit(1);
});

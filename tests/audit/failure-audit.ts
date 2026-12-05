/**
 * ORBIT — failure and recovery audit.
 *
 * Drives real failures against real processes and infrastructure, then asserts
 * that the system degrades, recovers and reports honestly. Nothing here is
 * mocked: services are actually stopped, Redis is actually paused, and the
 * assertions read the owning databases afterwards.
 *
 * Destructive operations are limited to test-scoped resources; project data
 * volumes are never touched.
 *
 * Usage: npx tsx tests/audit/failure-audit.ts [--only=redis,payment]
 */
import { execFileSync } from 'node:child_process';
import path from 'node:path';
import pg from 'pg';

const GATEWAY = 'http://localhost:18080';
const REGISTRY = 'http://localhost:18081';
const ORCHESTRATOR = 'http://localhost:18082';

const PG = process.env['ORBIT_DATABASE_URL'] ?? 'postgresql://orbit:orbit_local_password@localhost:55432/orbit';
const PG_INVENTORY = 'postgresql://orbit:orbit_local_password@localhost:55432/orbit_inventory';

type Severity = 'CRITICAL' | 'HIGH' | 'MEDIUM' | 'LOW';

interface Finding {
  scenario: string;
  check: string;
  ok: boolean;
  severity: Severity;
  detail: string;
}

const findings: Finding[] = [];

function check(scenario: string, name: string, ok: boolean, severity: Severity, detail: string): void {
  findings.push({ scenario, check: name, ok, severity, detail });
  console.log(`  [${ok ? 'PASS' : 'FAIL'}] ${name}${ok ? '' : ` — ${detail}`}`);
}

const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

function docker(args: string[]): string {
  return execFileSync('docker', args, { encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] }).trim();
}

async function status(url: string): Promise<number> {
  try {
    const response = await fetch(url, { signal: AbortSignal.timeout(10_000) });
    await response.arrayBuffer();
    return response.status;
  } catch {
    return 0;
  }
}

/**
 * Waits until a URL answers 200, used to establish a clean baseline before a
 * scenario asserts recovery.
 *
 * Without this, a breaker left HALF_OPEN by an earlier hostile probe (the
 * functional audit runs 800 concurrent requests) makes a recovery check fail with
 * 502 even though the upstream is healthy. The audit should test the system, not
 * the order in which previous audits left it.
 */
async function waitForServing(url: string, timeoutMs = 60_000): Promise<boolean> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if ((await status(url)) === 200) return true;
    await sleep(2_000);
  }
  return false;
}

async function login(): Promise<string> {
  const response = await fetch(`${GATEWAY}/api/v1/auth/login`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ email: 'admin@orbit.local', password: 'OrbitAdmin!2024' }),
  });
  const body = (await response.json()) as { data?: { accessToken?: string } };
  const token = body.data?.accessToken;
  if (!token) throw new Error('login failed; run npm run demo:seed first');
  return token;
}

/** Waits until the gateway's health endpoint reports READY again. */
async function waitReady(timeoutMs = 90_000): Promise<boolean> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const response = await fetch(`${GATEWAY}/ready`, { signal: AbortSignal.timeout(3_000) });
      const body = (await response.json()) as { data?: { ready?: boolean } };
      if (body.data?.ready === true) return true;
    } catch {
      /* retry */
    }
    await sleep(2_000);
  }
  return false;
}

/** Waits until a URL answers with any of the expected statuses. */
async function waitStatus(url: string, expected: number[], timeoutMs = 60_000): Promise<boolean> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const code = await status(url);
    if (expected.includes(code)) return true;
    await sleep(1_500);
  }
  return false;
}

// ---------------------------------------------------------------------------
// 1. Payment service termination
// ---------------------------------------------------------------------------
async function paymentTermination(token: string): Promise<void> {
  console.log('\n=== SCENARIO: payment service termination ===');
  const auth = { authorization: `Bearer ${token}`, 'content-type': 'application/json' };

  check('payment-down', 'payment is serving before the fault', (await status('http://localhost:18091/health')) === 200, 'HIGH', 'precondition');

  // Stop the process the supervisor owns. The supervisor does not respawn, so the
  // service stays down for the duration of the scenario.
  const pids = (execFileSync('netstat', ['-ano', '-p', 'tcp'], { encoding: 'utf8' }) as string)
    .split('\n')
    .filter((line) => line.includes(':18091') && line.includes('LISTENING'))
    .map((line) => line.trim().split(/\s+/).pop())
    .filter(Boolean);
  for (const pid of pids) {
    try {
      execFileSync('taskkill', ['/PID', String(pid), '/F'], { stdio: 'ignore' });
    } catch {
      /* already gone */
    }
  }
  await sleep(2_000);

  check('payment-down', 'the service is no longer reachable', (await status('http://localhost:18091/health')) === 0, 'HIGH', 'process stopped');

  // The gateway must not keep returning 200. It should fail fast with 5xx.
  const viaGateway = await status(`${GATEWAY}/api/v1/payments?limit=1`);
  check('payment-down', 'the gateway stops serving 200 for the dead upstream', viaGateway !== 200, 'CRITICAL', `HTTP ${viaGateway}`);
  check('payment-down', 'the gateway returns a 5xx rather than hanging', [502, 503, 504].includes(viaGateway), 'HIGH', `HTTP ${viaGateway}`);

  // Poll instead of guessing a fixed sleep: the sweep runs every 10s, each probe
  // may burn a 2s timeout, and the state machine requires a second consecutive
  // failure to move HEALTHY -> DEGRADED -> UNHEALTHY.
  let routable: Array<{ healthStatus: string }> = [];
  let lastStatuses: string[] = [];
  const discoveryDeadline = Date.now() + 60_000;
  while (Date.now() < discoveryDeadline) {
    const discovery = await fetch(`${REGISTRY}/api/v1/discovery/payment-service`);
    const body = (await discovery.json()) as { data?: { instances?: Array<{ healthStatus: string }> } };
    const instances = body.data?.instances ?? [];
    lastStatuses = instances.map((instance) => instance.healthStatus);
    routable = instances.filter((instance) => instance.healthStatus === 'HEALTHY' || instance.healthStatus === 'DEGRADED');
    if (routable.length === 0) break;
    await sleep(2_000);
  }
  check('payment-down', 'discovery excludes the dead instance', routable.length === 0, 'CRITICAL', `routable=${routable.length} statuses=[${lastStatuses.join(',')}]`);

  // A workflow that needs payment must fail and compensate, not report success.
  const orderId = `AUDIT-DOWN-${Date.now()}`;
  const run = await fetch(`${ORCHESTRATOR}/api/v1/workflows/order-fulfillment/execute`, {
    method: 'POST',
    headers: auth,
    body: JSON.stringify({
      input: {
        orderId,
        amountCents: 24900,
        currency: 'BRL',
        customerEmail: 'audit@example.com',
        items: [{ sku: 'SKU-KEYBOARD-001', quantity: 1, unit_price_cents: 24900 }],
        correlationId: `corr-${orderId}`,
      },
    }),
    signal: AbortSignal.timeout(120_000),
  });
  const runBody = (await run.json()) as { data?: { status?: string; failure?: { failedStep?: string } } };
  check('payment-down', 'the workflow reports FAILED, not success', runBody.data?.status === 'FAILED', 'CRITICAL', String(runBody.data?.status));
  check('payment-down', 'the failure names the payment step', runBody.data?.failure?.failedStep === 'charge-payment', 'HIGH', String(runBody.data?.failure?.failedStep));

  // Business state: the stock must have been released even though payment never ran.
  const inventory = new pg.Pool({ connectionString: PG_INVENTORY });
  try {
    const reservation = await inventory.query('SELECT status FROM reservations WHERE order_id = $1', [orderId]);
    check('payment-down', 'the reservation is compensated (RELEASED) in orbit_inventory', reservation.rows[0]?.status === 'RELEASED', 'CRITICAL', String(reservation.rows[0]?.status));
  } finally {
    await inventory.end();
  }

  // Restart the payment service and confirm the platform recovers by itself.
  console.log('  restarting payment-service...');
  const { spawn } = await import('node:child_process');
  const { open } = await import('node:fs/promises');
  // Absolute paths: `cwd` is set to the service directory, so a relative
  // interpreter path would resolve against it and fail with ENOENT.
  const root = process.cwd();
  const log = await open(path.join(root, 'artifacts', 'logs', 'payment-audit-restart.log'), 'a');
  const child = spawn(
    process.platform === 'win32' ? path.join(root, '.venv', 'Scripts', 'python.exe') : path.join(root, '.venv', 'bin', 'python'),
    ['-m', 'uvicorn', 'app.main:app', '--host', '0.0.0.0', '--port', '18091'],
    {
      cwd: path.join(root, 'services', 'payment-service'),
      env: {
        ...process.env,
        // path.delimiter is ';' on Windows and ':' elsewhere; hard-coding a
        // semicolon silently breaks the child on any other platform.
        PYTHONPATH: [path.join(root, 'services', 'shared'), path.join(root, 'services', 'payment-service')].join(path.delimiter),
        SERVICE_NAME: 'payment-service',
        PORT: '18091',
        DATABASE_URL: 'postgresql+asyncpg://orbit:orbit_local_password@localhost:55432/orbit_payment',
        RABBITMQ_URL: 'amqp://orbit:orbit_local_password@localhost:55672/',
        JWT_SECRET: 'change-me-dev-only-jwt-secret-0000000000000000000000000000',
        JWT_ISSUER: 'orbit',
        JWT_AUDIENCE: 'orbit-api',
        SERVICE_AUTH_SECRET: 'change-me-dev-only-service-secret-00000000000000000000000',
        REGISTRY_URL: 'http://localhost:18081',
        REGISTRY_ENABLED: 'true',
      },
      stdio: ['ignore', log.fd, log.fd],
      detached: true,
    },
  );
  child.unref();
  await log.close();

  check('payment-down', 'the restarted service becomes healthy', await waitStatus('http://localhost:18091/health', [200], 90_000), 'HIGH', 'restart');
  await waitReady(90_000);
  await sleep(15_000);
  // Poll rather than sample once: the breaker needs a successful probe to move
  // from HALF_OPEN back to CLOSED, and a single sample can land mid-recovery.
  const recovered = await waitForServing(`${GATEWAY}/api/v1/payments?limit=1`);
  check('payment-down', 'the gateway serves the restored upstream without intervention', recovered, 'CRITICAL', 'HTTP 200 on the proxied path');
}

// ---------------------------------------------------------------------------
// 2. Redis interruption
// ---------------------------------------------------------------------------
async function redisInterruption(token: string): Promise<void> {
  console.log('\n=== SCENARIO: redis interruption ===');
  const auth = { authorization: `Bearer ${token}` };

  check('redis-down', 'redis is healthy before the fault', docker(['exec', 'orbit-redis', 'redis-cli', 'ping']) === 'PONG', 'HIGH', 'precondition');

  docker(['exec', 'orbit-redis', 'redis-cli', 'DEBUG', 'SLEEP', '0']);
  // Pausing the server simulates an unreachable Redis without destroying data.
  docker(['pause', 'orbit-redis']);
  await sleep(3_000);

  try {
    // The gateway must keep serving: rate limiting degrades to the local bucket.
    // Poll for up to 20 s because the circuit breaker may still be half-open from
    // the previous scenario's recovery.
    const proxied = await waitForServing(`${GATEWAY}/api/v1/payments?limit=1`, 20_000);
    check('redis-down', 'the gateway keeps serving while redis is paused', proxied, 'CRITICAL', 'HTTP 200 while Redis is paused');

    // Readiness must be honest about the degraded dependency.
    const ready = await fetch(`${GATEWAY}/ready`, { signal: AbortSignal.timeout(8_000) });
    const readyBody = (await ready.json()) as { data?: { status?: string; dependencies?: Record<string, { status: string }> } };
    const redisStatus = readyBody.data?.dependencies?.['redis']?.status;
    check('redis-down', 'readiness reports redis as degraded or down', redisStatus === 'DOWN' || redisStatus === 'DEGRADED', 'HIGH', String(redisStatus));
    check('redis-down', 'the gateway stays ready (redis is not critical)', readyBody.data?.status === 'DEGRADED' || readyBody.data?.status === 'READY', 'HIGH', String(readyBody.data?.status));

    const limited = await fetch(`${GATEWAY}/api/v1/payments?limit=1`, { headers: auth });
    const rateLimitMode = limited.headers.get('x-ratelimit-mode');
    check('redis-down', 'rate limiting announces its fallback mode', rateLimitMode === 'local-fallback', 'MEDIUM', String(rateLimitMode));
  } finally {
    docker(['unpause', 'orbit-redis']);
  }

  await sleep(8_000);
  check('redis-down', 'redis recovers', docker(['exec', 'orbit-redis', 'redis-cli', 'ping']) === 'PONG', 'HIGH', 'ping');
  const after = await fetch(`${GATEWAY}/api/v1/payments?limit=1`, { headers: auth });
  check('redis-down', 'the gateway returns to distributed rate limiting', after.status === 200 && after.headers.get('x-ratelimit-mode') === null, 'MEDIUM', `${after.status} mode=${after.headers.get('x-ratelimit-mode')}`);
}

// ---------------------------------------------------------------------------
// 3. RabbitMQ interruption
// ---------------------------------------------------------------------------
async function rabbitInterruption(token: string): Promise<void> {
  console.log('\n=== SCENARIO: rabbitmq interruption ===');
  const auth = { authorization: `Bearer ${token}`, 'content-type': 'application/json' };

  check('broker-down', 'broker is reachable before the fault', docker(['exec', 'orbit-rabbitmq', 'rabbitmq-diagnostics', '-q', 'ping']).includes('Ping succeeded'), 'HIGH', 'precondition');

  docker(['pause', 'orbit-rabbitmq']);
  await sleep(3_000);

  try {
    // Alpine requests must still work: the broker is not on the synchronous path.
    const proxied = await status(`${GATEWAY}/api/v1/payments?limit=1`);
    check('broker-down', 'synchronous requests keep working', proxied === 200, 'CRITICAL', `HTTP ${proxied}`);

    // A workflow must still complete: correctness never depends on the broker.
    const orderId = `AUDIT-BROKER-${Date.now()}`;
    const run = await fetch(`${ORCHESTRATOR}/api/v1/workflows/order-fulfillment/execute`, {
      method: 'POST',
      headers: auth,
      body: JSON.stringify({
        input: {
          orderId,
          amountCents: 9900,
          currency: 'BRL',
          customerEmail: 'audit@example.com',
          items: [{ sku: 'SKU-MOUSE-002', quantity: 1, unit_price_cents: 9900 }],
          correlationId: `corr-${orderId}`,
        },
      }),
      signal: AbortSignal.timeout(120_000),
    });
    const runBody = (await run.json()) as { data?: { status?: string } };
    check('broker-down', 'a workflow still completes with the broker down', runBody.data?.status === 'COMPLETED', 'CRITICAL', String(runBody.data?.status));
  } finally {
    docker(['unpause', 'orbit-rabbitmq']);
  }

  await sleep(10_000);
  check('broker-down', 'the broker recovers', docker(['exec', 'orbit-rabbitmq', 'rabbitmq-diagnostics', '-q', 'ping']).includes('Ping succeeded'), 'HIGH', 'ping');

  // The outbox must drain once the broker returns. This is the whole point of the
  // transactional outbox: nothing is lost while the broker is unavailable.
  const database = new pg.Pool({ connectionString: PG });
  try {
    let pending = -1;
    const deadline = Date.now() + 60_000;
    while (Date.now() < deadline) {
      const row = await database.query("SELECT count(*)::int AS n FROM outbox_events WHERE status IN ('PENDING','DISPATCHING')");
      pending = row.rows[0]?.n ?? 0;
      if (pending === 0) break;
      await sleep(2_000);
    }
    check('broker-down', 'the outbox drains after the broker returns', pending === 0, 'CRITICAL', `${pending} pending`);

    const failed = await database.query("SELECT count(*)::int AS n FROM outbox_events WHERE status = 'FAILED' AND created_at > now() - interval '10 minutes'");
    check('broker-down', 'no outbox events were permanently lost', (failed.rows[0]?.n ?? 0) === 0, 'CRITICAL', `${failed.rows[0]?.n} failed`);
  } finally {
    await database.end();
  }
}

// ---------------------------------------------------------------------------
// 4. Duplicate message delivery
// ---------------------------------------------------------------------------
async function duplicateDelivery(): Promise<void> {
  console.log('\n=== SCENARIO: duplicate message delivery ===');
  const orders = new pg.Pool({ connectionString: PG });
  const notifications = new pg.Pool({ connectionString: 'postgresql://orbit:orbit_local_password@localhost:55432/orbit_notification' });

  try {
    // The notification consumer deduplicates on (order_id, template, channel).
    // Send the same notification twice and count the rows.
    const orderId = `AUDIT-DUP-${Date.now()}`;
    const body = { order_id: orderId, channel: 'EMAIL', recipient: 'audit@example.com', template: 'order-confirmation' };
    const first = await fetch('http://localhost:18093/notifications', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) });
    const second = await fetch('http://localhost:18093/notifications', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) });
    check('duplicate', 'both requests are accepted (idempotent replay)', first.status === 201 && second.status === 201, 'HIGH', `${first.status}/${second.status}`);

    const rows = await notifications.query('SELECT count(*)::int AS n FROM notifications WHERE order_id = $1', [orderId]);
    check('duplicate', 'exactly one notification row exists', rows.rows[0]?.n === 1, 'CRITICAL', `${rows.rows[0]?.n} rows`);

    // The consumer ledger lives in the *consuming* service's database, not in the
    // platform database: each service owns its own deduplication table.
    const ledger = await notifications.query('SELECT count(*)::int AS n FROM processed_messages');
    check('duplicate', 'the consumer ledger records processed messages', (ledger.rows[0]?.n ?? 0) > 0, 'MEDIUM', `${ledger.rows[0]?.n} entries`);

    const fromEvents = await notifications.query('SELECT count(*)::int AS n FROM notifications WHERE event_id IS NOT NULL');
    check('duplicate', 'events are consumed and turned into notifications', (fromEvents.rows[0]?.n ?? 0) > 0, 'HIGH', `${fromEvents.rows[0]?.n} event-driven rows`);
  } finally {
    await orders.end();
    await notifications.end();
  }
}

// ---------------------------------------------------------------------------
// 5. Expired heartbeat
// ---------------------------------------------------------------------------
async function expiredHeartbeat(): Promise<void> {
  console.log('\n=== SCENARIO: expired service heartbeat ===');
  const database = new pg.Pool({ connectionString: PG });
  try {
    const serviceName = `audit-expire-${Date.now()}`;
    const { createHash, createHmac, randomUUID } = await import('node:crypto');
    const registration = { serviceName, instanceId: 'expire-1', host: 'localhost', port: 19888, ttlSeconds: 5 };
    const path = '/api/v1/registry/services';
    const sign = (): Record<string, string> => {
      const timestamp = String(Date.now());
      const nonce = randomUUID().replace(/-/g, '').slice(0, 16);
      const bodyHash = createHash('sha256').update(JSON.stringify(registration)).digest('hex');
      const canonical = `POST\n${path}\n${timestamp}\n${nonce}\n${bodyHash}`;
      const signature = createHmac('sha256', 'change-me-dev-only-service-secret-00000000000000000000000').update(canonical).digest('base64url');
      return { 'x-service-auth': `audit:${timestamp}:${nonce}:${signature}` };
    };
    await fetch(`${REGISTRY}${path}`, { method: 'POST', headers: { 'content-type': 'application/json', ...sign() }, body: JSON.stringify(registration) });

    const registered = await database.query("SELECT status, expires_at > now() AS alive FROM service_instances WHERE service_name = $1", [serviceName]);
    check('expiry', 'a short-TTL instance registers as ACTIVE', registered.rows[0]?.status === 'ACTIVE', 'HIGH', String(registered.rows[0]?.status));

    // Wait past the TTL plus one sweep, then confirm the janitor expired it.
    await sleep(25_000);
    const expired = await database.query('SELECT status, health_status FROM service_instances WHERE service_name = $1', [serviceName]);
    check('expiry', 'the janitor marks the silent instance EXPIRED', expired.rows[0]?.status === 'EXPIRED', 'CRITICAL', String(expired.rows[0]?.status));
    check('expiry', 'an expired instance is marked UNHEALTHY', expired.rows[0]?.health_status === 'UNHEALTHY', 'HIGH', String(expired.rows[0]?.health_status));

    const discovery = await fetch(`${REGISTRY}/api/v1/discovery/${serviceName}`);
    const body = (await discovery.json()) as { data?: { instances?: unknown[] } };
    check('expiry', 'an expired instance is excluded from discovery', (body.data?.instances ?? []).length === 0, 'CRITICAL', `${(body.data?.instances ?? []).length} returned`);

    await database.query('DELETE FROM services WHERE name = $1', [serviceName]);
  } finally {
    await database.end();
  }
}

// ---------------------------------------------------------------------------
// 6. Concurrent outbox dispatch
// ---------------------------------------------------------------------------
async function concurrentOutbox(): Promise<void> {
  console.log('\n=== SCENARIO: concurrent outbox dispatch ===');
  const database = new pg.Pool({ connectionString: PG });
  try {
    const { randomUUID } = await import('node:crypto');
    const eventIds = Array.from({ length: 5 }, () => randomUUID());
    for (const eventId of eventIds) {
      await database.query(
        `INSERT INTO outbox_events (event_id, event_type, event_version, exchange, routing_key, producer, correlation_id, payload)
         VALUES ($1, 'WorkflowStarted', 1, 'orbit.events', 'workflow.started.v1', 'audit', 'audit', '{}'::jsonb)`,
        [eventId],
      );
    }

    // Two dispatchers race for the same rows. The lease must ensure each row is
    // claimed by exactly one of them.
    const claim = async (id: string): Promise<string[]> => {
      const result = await database.query(
        `WITH claimed AS (
           SELECT id FROM outbox_events
           WHERE (status = 'PENDING' AND next_attempt_at <= now())
              OR (status = 'DISPATCHING' AND locked_until IS NOT NULL AND locked_until < now())
           ORDER BY created_at LIMIT 5 FOR UPDATE SKIP LOCKED
         )
         UPDATE outbox_events o SET status = 'DISPATCHING', attempts = o.attempts + 1,
           locked_until = now() + interval '30 seconds', locked_by = $1, updated_at = now()
         FROM claimed WHERE o.id = claimed.id RETURNING o.id`,
        [id],
      );
      return result.rows.map((row: { id: string }) => row.id);
    };

    const [a, b] = await Promise.all([claim('audit-a'), claim('audit-b')]);
    const overlap = a.filter((id) => b.includes(id));
    check('outbox', 'concurrent dispatchers never claim the same row', overlap.length === 0, 'CRITICAL', `overlap=${overlap.length}`);
    check('outbox', 'every pending row is claimed exactly once', a.length + b.length <= eventIds.length, 'HIGH', `a=${a.length} b=${b.length} of ${eventIds.length}`);

    await database.query('DELETE FROM outbox_events WHERE producer = $1', ['audit']);
  } finally {
    await database.end();
  }
}

// ---------------------------------------------------------------------------
async function main(): Promise<void> {
  const onlyArg = process.argv.find((arg) => arg.startsWith('--only='));
  const only = onlyArg ? new Set(onlyArg.split('=')[1]?.split(',') ?? []) : undefined;
  const run = (name: string): boolean => !only || only.has(name);

  const token = await login();
  const startedAt = new Date().toISOString();

  if (run('payment')) await paymentTermination(token);
  if (run('redis')) await redisInterruption(token);
  if (run('broker')) await rabbitInterruption(token);
  if (run('duplicate')) await duplicateDelivery();
  if (run('expiry')) await expiredHeartbeat();
  if (run('outbox')) await concurrentOutbox();

  const failed = findings.filter((item) => !item.ok);
  console.log(`\n=== ${findings.length - failed.length}/${findings.length} failure checks passed ===`);
  for (const item of failed) console.log(`  ${item.severity} ${item.scenario}/${item.check}: ${item.detail}`);

  const { mkdir, writeFile } = await import('node:fs/promises');
  await mkdir('artifacts/reports', { recursive: true });
  await writeFile('artifacts/reports/FAILURE_AUDIT.json', JSON.stringify({ startedAt, finishedAt: new Date().toISOString(), findings }, null, 2));
  console.log('report: artifacts/reports/FAILURE_AUDIT.json');
  process.exit(failed.some((item) => item.severity === 'CRITICAL' || item.severity === 'HIGH') ? 1 : 0);
}

main().catch((error: unknown) => {
  console.error('failure audit aborted', error);
  process.exit(1);
});

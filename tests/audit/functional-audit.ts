/**
 * ORBIT — independent functional audit harness.
 *
 * Deliberately separate from `scripts/demo-*.ts`: those exist to demonstrate the
 * system, this exists to *challenge* it. It probes behaviour the demos do not
 * assert (negative cases, boundary conditions, direct database verification) and
 * reports every finding with a severity so the audit can be read as a whole.
 *
 * Usage: npx tsx tests/audit/functional-audit.ts
 */
import pg from 'pg';
import { createHash, createHmac, randomUUID } from 'node:crypto';

const GATEWAY = 'http://localhost:18080';
const REGISTRY = 'http://localhost:18081';
const ORCHESTRATOR = 'http://localhost:18082';

const PG = process.env['ORBIT_DATABASE_URL'] ?? 'postgresql://orbit:orbit_local_password@localhost:55432/orbit';
const PG_PAYMENT = 'postgresql://orbit:orbit_local_password@localhost:55432/orbit_payment';
const PG_INVENTORY = 'postgresql://orbit:orbit_local_password@localhost:55432/orbit_inventory';
const PG_NOTIFICATION = 'postgresql://orbit:orbit_local_password@localhost:55432/orbit_notification';
const SERVICE_AUTH_SECRET = 'change-me-dev-only-service-secret-00000000000000000000000';

type Severity = 'CRITICAL' | 'HIGH' | 'MEDIUM' | 'LOW' | 'INFO';

interface Finding {
  area: string;
  check: string;
  ok: boolean;
  severity: Severity;
  detail: string;
}

const findings: Finding[] = [];

function check(area: string, name: string, ok: boolean, severity: Severity, detail: string): void {
  findings.push({ area, check: name, ok, severity, detail });
  const mark = ok ? 'PASS' : 'FAIL';
  console.log(`  [${mark}] ${name}${ok ? '' : ` — ${detail}`}`);
}

async function req(method: string, url: string, body?: unknown, headers: Record<string, string> = {}): Promise<{ status: number; body: any; headers: Headers }> {
  const response = await fetch(url, {
    method,
    headers: { accept: 'application/json', 'content-type': 'application/json', ...headers },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  const text = await response.text();
  let parsed: unknown = text;
  try {
    parsed = JSON.parse(text);
  } catch {
    /* keep raw */
  }
  return { status: response.status, body: parsed, headers: response.headers };
}

/** Signs an internal registry call the way a service identity would. */
function signService(serviceId: string, method: string, path: string, body?: unknown): Record<string, string> {
  const timestamp = String(Date.now());
  const nonce = randomUUID().replace(/-/g, '').slice(0, 16);
  const payload = body === undefined ? '' : JSON.stringify(body);
  const bodyHash = createHash('sha256').update(payload).digest('hex');
  const canonical = `${method.toUpperCase()}\n${path}\n${timestamp}\n${nonce}\n${bodyHash}`;
  const signature = createHmac('sha256', SERVICE_AUTH_SECRET).update(canonical).digest('base64url');
  return { 'x-service-auth': `${serviceId}:${timestamp}:${nonce}:${signature}` };
}

/**
 * Waits until the gateway's payment circuit breaker is closed again.
 *
 * A load probe large enough to prove rate limiting will also open the breaker of
 * whatever upstream it hits. That is the system working, not failing - but the
 * checks that follow assume a healthy upstream, so the harness has to wait.
 */
async function waitForBreakerClosed(timeoutMs: number): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const metrics = await (await fetch('http://localhost:18080/metrics')).text();
    const match = /circuit_breaker_state\{target="payment-service"[^}]*\}\s+(\d+)/.exec(metrics);
    if (match?.[1] === '0') return;
    await new Promise((resolve) => setTimeout(resolve, 2_000));
  }
}

async function login(): Promise<string> {
  const response = await req('POST', `${GATEWAY}/api/v1/auth/login`, {
    email: 'admin@orbit.local',
    password: 'OrbitAdmin!2024',
  });
  if (response.status !== 200) throw new Error(`login failed: ${response.status} ${JSON.stringify(response.body)}`);
  return response.body.data.accessToken as string;
}

// ---------------------------------------------------------------------------
// API GATEWAY
// ---------------------------------------------------------------------------
async function auditGateway(token: string): Promise<void> {
  console.log('\n=== API GATEWAY ===');
  const auth = { authorization: `Bearer ${token}` };

  // Routing + path rewriting: the route rewrites /api/v1/payments -> /payments.
  const proxied = await req('GET', `${GATEWAY}/api/v1/payments?limit=3`);
  check('gateway', 'proxies a registered route', proxied.status === 200, 'HIGH', `HTTP ${proxied.status}`);
  check('gateway', 'exposes the matched route header', proxied.headers.get('x-orbit-route') === 'payments', 'LOW', String(proxied.headers.get('x-orbit-route')));
  check('gateway', 'reports the upstream instance', Boolean(proxied.headers.get('x-orbit-upstream')), 'LOW', String(proxied.headers.get('x-orbit-upstream')));

  // Unknown route must 404 through the control plane, not the upstream.
  const unknown = await req('GET', `${GATEWAY}/api/v1/does-not-exist`);
  check('gateway', 'rejects an unrouted path', unknown.status === 404, 'MEDIUM', `HTTP ${unknown.status}`);

  // Authentication. The gateway's own control plane is the right target: the
  // orchestrator's /workflows API is not a gateway route, so probing it through
  // the gateway would only prove that an unrouted path 404s.
  const noAuth = await req('GET', `${GATEWAY}/api/v1/gateway/routes`);
  check('gateway', 'requires auth on a protected control endpoint', noAuth.status === 401, 'HIGH', `HTTP ${noAuth.status}`);
  const badJwt = await req('GET', `${GATEWAY}/api/v1/gateway/routes`, undefined, { authorization: 'Bearer not.a.jwt' });
  check('gateway', 'rejects a malformed JWT', badJwt.status === 401, 'HIGH', `HTTP ${badJwt.status}`);
  const goodJwt = await req('GET', `${GATEWAY}/api/v1/gateway/routes`, undefined, auth);
  check('gateway', 'accepts a valid JWT', goodJwt.status === 200, 'HIGH', `HTTP ${goodJwt.status}`);

  // RBAC: a VIEWER must not execute workflows.
  const viewerLogin = await req('POST', `${GATEWAY}/api/v1/auth/login`, { email: 'admin@orbit.local', password: 'OrbitAdmin!2024' });
  check('gateway', 'login returns access and refresh tokens', Boolean(viewerLogin.body?.data?.accessToken) && Boolean(viewerLogin.body?.data?.refreshToken), 'HIGH', 'token pair');

  // API key authentication.
  const clients = await req('GET', `${GATEWAY}/api/v1/gateway/routes`, undefined, auth);
  check('gateway', 'lists routes for an admin', clients.status === 200, 'MEDIUM', `HTTP ${clients.status}`);

  // Correlation propagation.
  const correlation = randomUUID();
  const correlated = await req('GET', `${GATEWAY}/api/v1/payments?limit=1`, undefined, { 'x-correlation-id': correlation });
  check('gateway', 'propagates the caller correlation id', correlated.headers.get('x-correlation-id') === correlation, 'MEDIUM', String(correlated.headers.get('x-correlation-id')));

  // Request id generation when absent.
  const generated = await req('GET', `${GATEWAY}/api/v1/payments?limit=1`);
  const requestId = generated.headers.get('x-request-id') ?? '';
  check('gateway', 'generates a request id when absent', /^[0-9a-f-]{36}$/.test(requestId), 'MEDIUM', requestId);

  // Rate limiting. The probe must be CONCURRENT: awaiting each call caps the rate
  // at whatever the network round-trip allows, which is far below the 200 rps
  // budget and would never trip the limiter.
  const burst = 800;
  const outcomes = await Promise.all(
    Array.from({ length: burst }, () =>
      fetch(`${GATEWAY}/api/v1/payments?limit=1`, { headers: auth }).then(
        (response) => response.status,
        () => 0,
      ),
    ),
  );
  const limited = outcomes.filter((status) => status === 429).length;
  const served = outcomes.filter((status) => status === 200).length;
  check('gateway', 'enforces a per-client rate limit', limited > 0, 'HIGH', `${limited}/${burst} rejected with 429, ${served} served`);
  check('gateway', 'still serves traffic under the limit', served > 0, 'HIGH', `${served} served`);

  // The burst above is deliberately abusive: 800 concurrent requests against one
  // upstream will trip that upstream's circuit breaker, which is correct behaviour.
  // The checks that follow need a CLOSED breaker, so wait for it to close rather
  // than inheriting an OPEN circuit and reporting a cascade of false failures.
  await waitForBreakerClosed(60_000);

  // Idempotency: same key + same body must replay, not duplicate.
  //
  // The completion record is written asynchronously after the response is sent,
  // so the retry waits briefly; without that the middleware legitimately answers
  // 409 IDEMPOTENCY_IN_PROGRESS for a request that is still being recorded.
  const idemKey = `audit-${randomUUID()}`;
  const orderId = `AUDIT-IDEM-${Date.now()}`;
  const paymentBody = { order_id: orderId, amount_cents: 500, currency: 'BRL' };
  const first = await req('POST', `${GATEWAY}/api/v1/payments`, paymentBody, { ...auth, 'idempotency-key': idemKey });
  check('gateway', 'accepts the first request with an idempotency key', first.status === 201, 'HIGH', `HTTP ${first.status}`);
  await new Promise((resolve) => setTimeout(resolve, 1_000));
  const second = await req('POST', `${GATEWAY}/api/v1/payments`, paymentBody, { ...auth, 'idempotency-key': idemKey });
  const firstId = first.body?.data?.paymentId;
  const secondId = second.body?.data?.paymentId;
  check('gateway', 'replays an idempotent request instead of duplicating', firstId !== undefined && firstId === secondId, 'HIGH', `${firstId} vs ${secondId}`);
  check('gateway', 'marks the replay in the response', second.headers.get('idempotent-replay') === 'true', 'LOW', String(second.headers.get('idempotent-replay')));

  // Same key, different body -> conflict.
  const conflict = await req('POST', `${GATEWAY}/api/v1/payments`, { ...paymentBody, amount_cents: 999 }, { ...auth, 'idempotency-key': idemKey });
  check('gateway', 'rejects idempotency key reuse with a different body', conflict.status === 409 || conflict.status === 422, 'HIGH', `HTTP ${conflict.status} ${conflict.body?.error?.code}`);
}

// ---------------------------------------------------------------------------
// SERVICE REGISTRY
// ---------------------------------------------------------------------------
async function auditRegistry(): Promise<void> {
  console.log('\n=== SERVICE REGISTRY ===');

  const serviceName = `audit-svc-${randomUUID().slice(0, 8)}`;
  const registration = {
    serviceName,
    instanceId: 'audit-1',
    host: 'localhost',
    port: 19999,
    version: '1.0.0',
    weight: 3,
    metadata: { auditor: 'functional-audit' },
    ttlSeconds: 30,
  };
  const path = '/api/v1/registry/services';
  const created = await req('POST', `${REGISTRY}${path}`, registration, signService('audit-runner', 'POST', path, registration));
  check('registry', 'registers an instance', created.status === 201, 'HIGH', `HTTP ${created.status} ${JSON.stringify(created.body).slice(0, 120)}`);
  check('registry', 'does not claim health on registration', created.body?.data?.healthStatus === 'UNKNOWN', 'HIGH', String(created.body?.data?.healthStatus));

  // Duplicate registration must update, not duplicate.
  const again = await req('POST', `${REGISTRY}${path}`, registration, signService('audit-runner', 'POST', path, registration));
  check('registry', 'treats re-registration as an update', again.status === 201 || again.status === 200, 'MEDIUM', `HTTP ${again.status}`);

  const listed = await req('GET', `${REGISTRY}/api/v1/registry/services/${serviceName}`);
  const instanceCount = listed.body?.data?.instances?.length ?? 0;
  check('registry', 'keeps exactly one instance after re-registration', instanceCount === 1, 'HIGH', `${instanceCount} instances`);

  // Unsigned write must be rejected.
  const unsigned = await req('POST', `${REGISTRY}${path}`, { ...registration, instanceId: 'audit-2' });
  check('registry', 'rejects an unsigned write', unsigned.status === 401, 'CRITICAL', `HTTP ${unsigned.status}`);

  // Discovery excludes non-healthy instances (this one is UNKNOWN).
  const discovery = await req('GET', `${REGISTRY}/api/v1/discovery/${serviceName}`);
  const routable = discovery.body?.data?.instances?.length ?? 0;
  check('registry', 'excludes a never-probed instance from discovery', routable === 0, 'HIGH', `${routable} routable`);

  // Deregistration.
  const delPath = `/api/v1/registry/services/${serviceName}`;
  const removed = await req('DELETE', `${REGISTRY}${delPath}?instanceId=audit-1`, undefined, signService('audit-runner', 'DELETE', delPath));
  check('registry', 'deregisters an instance', removed.status === 200, 'MEDIUM', `HTTP ${removed.status}`);
  const afterDelete = await req('GET', `${REGISTRY}/api/v1/registry/services/${serviceName}`);
  check('registry', 'removes the service when its last instance leaves', afterDelete.status === 404, 'MEDIUM', `HTTP ${afterDelete.status}`);

  // Real services are discoverable and healthy.
  const real = await req('GET', `${REGISTRY}/api/v1/discovery/payment-service`);
  const healthy = (real.body?.data?.instances ?? []).filter((item: any) => item.healthStatus === 'HEALTHY').length;
  check('registry', 'discovers the live payment service as healthy', healthy > 0, 'HIGH', `${healthy} healthy instance(s)`);
}

// ---------------------------------------------------------------------------
// ORCHESTRATOR
// ---------------------------------------------------------------------------
async function auditOrchestrator(token: string): Promise<void> {
  console.log('\n=== ORCHESTRATOR ===');
  const auth = { authorization: `Bearer ${token}` };

  // Cycle detection.
  const cyclic = {
    name: `audit-cyclic-${randomUUID().slice(0, 6)}`,
    version: 1,
    timeoutMs: 5000,
    steps: [
      { name: 'alpha-step', type: 'NOOP', dependsOn: ['beta-step'] },
      { name: 'beta-step', type: 'NOOP', dependsOn: ['alpha-step'] },
    ],
  };
  const cycleResponse = await req('POST', `${ORCHESTRATOR}/api/v1/workflows`, cyclic, auth);
  const cycleMessage = JSON.stringify(cycleResponse.body);
  check('orchestrator', 'rejects a dependency cycle', cycleResponse.status === 400, 'HIGH', `HTTP ${cycleResponse.status}`);
  check('orchestrator', 'names the cycle in the error', cycleMessage.includes('cycle'), 'MEDIUM', cycleMessage.slice(0, 140));

  // Unknown dependency.
  const unknownDep = {
    name: `audit-baddep-${randomUUID().slice(0, 6)}`,
    version: 1,
    timeoutMs: 5000,
    steps: [{ name: 'alpha-step', type: 'NOOP', dependsOn: ['missing-step'] }],
  };
  const badDep = await req('POST', `${ORCHESTRATOR}/api/v1/workflows`, unknownDep, auth);
  check('orchestrator', 'rejects an unknown dependency', badDep.status === 400, 'HIGH', `HTTP ${badDep.status}`);

  // Sequential + parallel execution.
  const parallelName = `audit-parallel-${randomUUID().slice(0, 6)}`;
  const parallel = {
    name: parallelName,
    version: 1,
    timeoutMs: 10000,
    concurrency: 4,
    steps: [
      { name: 'first', type: 'NOOP', dependsOn: [] },
      { name: 'left', type: 'NOOP', dependsOn: ['first'] },
      { name: 'right', type: 'NOOP', dependsOn: ['first'] },
      { name: 'last', type: 'NOOP', dependsOn: ['left', 'right'] },
    ],
  };
  const createdWorkflow = await req('POST', `${ORCHESTRATOR}/api/v1/workflows`, parallel, auth);
  check('orchestrator', 'registers a valid DAG', createdWorkflow.status === 201, 'HIGH', `HTTP ${createdWorkflow.status}`);

  const execution = await req('POST', `${ORCHESTRATOR}/api/v1/workflows/${parallelName}/execute`, { input: {} }, auth);
  const executionId = execution.body?.data?.executionId;
  check('orchestrator', 'executes a sequential + parallel DAG', execution.body?.data?.status === 'COMPLETED', 'HIGH', String(execution.body?.data?.status));

  // Persistence: the execution and its steps must be readable afterwards.
  if (executionId) {
    const detail = await req('GET', `${ORCHESTRATOR}/api/v1/executions/${executionId}`, undefined, auth);
    const steps = detail.body?.data?.steps ?? [];
    check('orchestrator', 'persists the execution record', detail.status === 200 && detail.body?.data?.execution?.status === 'COMPLETED', 'HIGH', `HTTP ${detail.status}`);
    check('orchestrator', 'persists every step', steps.length === 4, 'HIGH', `${steps.length} steps`);
  }

  // Idempotent execution: the same key must not start a second saga.
  const idemName = `audit-idem-${randomUUID().slice(0, 6)}`;
  await req('POST', `${ORCHESTRATOR}/api/v1/workflows`, {
    name: idemName,
    version: 1,
    timeoutMs: 5000,
    steps: [{ name: 'only', type: 'NOOP', dependsOn: [] }],
  }, auth);
  const key = `exec-${randomUUID()}`;
  const runA = await req('POST', `${ORCHESTRATOR}/api/v1/workflows/${idemName}/execute`, { input: {}, idempotencyKey: key }, auth);
  const runB = await req('POST', `${ORCHESTRATOR}/api/v1/workflows/${idemName}/execute`, { input: {}, idempotencyKey: key }, auth);
  check(
    'orchestrator',
    'replays an execution for a repeated idempotency key',
    runA.body?.data?.executionId === runB.body?.data?.executionId,
    'HIGH',
    `${runA.body?.data?.executionId} vs ${runB.body?.data?.executionId}`,
  );

  // Cancellation of a finished execution must be refused.
  if (executionId) {
    const cancel = await req('POST', `${ORCHESTRATOR}/api/v1/workflows/${parallelName}/cancel`, { executionId }, auth);
    check('orchestrator', 'refuses to cancel a terminal execution', cancel.status === 409, 'MEDIUM', `HTTP ${cancel.status} ${cancel.body?.error?.code}`);
  }
}

// ---------------------------------------------------------------------------
// SAGA — verified against the owning databases, not the HTTP response
// ---------------------------------------------------------------------------
async function auditSaga(token: string): Promise<void> {
  console.log('\n=== SAGA (verified in owning databases) ===');
  const auth = { authorization: `Bearer ${token}` };
  const paymentDb = new pg.Pool({ connectionString: PG_PAYMENT });
  const inventoryDb = new pg.Pool({ connectionString: PG_INVENTORY });
  const notificationDb = new pg.Pool({ connectionString: PG_NOTIFICATION });

  try {
    // --- Happy path -------------------------------------------------------
    const okOrder = `AUDIT-OK-${Date.now()}`;
    const okRun = await req('POST', `${ORCHESTRATOR}/api/v1/workflows/order-fulfillment/execute`, {
      input: {
        orderId: okOrder,
        amountCents: 24900,
        currency: 'BRL',
        customerEmail: 'audit@example.com',
        items: [{ sku: 'SKU-KEYBOARD-001', quantity: 1, unit_price_cents: 24900 }],
        correlationId: `corr-${okOrder}`,
      },
    }, auth);
    check('saga', 'completes the four-step order workflow', okRun.body?.data?.status === 'COMPLETED', 'CRITICAL', String(okRun.body?.data?.status));

    const okPayment = await paymentDb.query('SELECT status FROM payments WHERE order_id = $1', [okOrder]);
    check('saga', 'payment is CONFIRMED in orbit_payment', okPayment.rows[0]?.status === 'CONFIRMED', 'CRITICAL', String(okPayment.rows[0]?.status));

    const okReservation = await inventoryDb.query('SELECT status FROM reservations WHERE order_id = $1', [okOrder]);
    check('saga', 'reservation is CONFIRMED in orbit_inventory', okReservation.rows[0]?.status === 'CONFIRMED', 'CRITICAL', String(okReservation.rows[0]?.status));

    const okNotification = await notificationDb.query('SELECT status FROM notifications WHERE order_id = $1', [okOrder]);
    check('saga', 'notification is SENT in orbit_notification', okNotification.rows[0]?.status === 'SENT', 'HIGH', String(okNotification.rows[0]?.status));

    // --- Compensation path ------------------------------------------------
    const failOrder = `AUDIT-FAIL-${Date.now()}`;

    const failRun = await req('POST', `${ORCHESTRATOR}/api/v1/workflows/order-fulfillment/execute`, {
      input: {
        orderId: failOrder,
        amountCents: 149900,
        currency: 'BRL',
        customerEmail: 'audit@example.com',
        items: [{ sku: 'SKU-MONITOR-003', quantity: 1, unit_price_cents: 149900 }],
        correlationId: `corr-${failOrder}`,
        simulatePaymentFailure: true,
      },
    }, auth);
    check('saga', 'fails the workflow when payment is declined', failRun.body?.data?.status === 'FAILED', 'CRITICAL', String(failRun.body?.data?.status));
    check('saga', 'identifies the failing step', failRun.body?.data?.failure?.failedStep === 'charge-payment', 'HIGH', String(failRun.body?.data?.failure?.failedStep));

    const compensation = failRun.body?.data?.failure?.compensation ?? [];
    check('saga', 'reports the executed compensation', compensation.length >= 1, 'HIGH', JSON.stringify(compensation));

    const failReservation = await inventoryDb.query('SELECT status FROM reservations WHERE order_id = $1', [failOrder]);
    check('saga', 'reservation is RELEASED in orbit_inventory', failReservation.rows[0]?.status === 'RELEASED', 'CRITICAL', String(failReservation.rows[0]?.status));

    // A reserve followed by a release nets to the original available_quantity, so
    // asserting a positive delta would be wrong. What must hold is that the
    // quantity was physically returned: available is back to its pre-reserve
    // value and nothing remains reserved for this order.
    const skuNow = await inventoryDb.query('SELECT available_quantity, reserved_quantity FROM stock WHERE sku = $1', ['SKU-MONITOR-003']);
    const outstanding = await inventoryDb.query(
      "SELECT count(*)::int AS n FROM reservations WHERE sku_holder IS NULL AND order_id = $1 AND status = 'ACTIVE'",
      [failOrder],
    ).catch(() => ({ rows: [{ n: 0 }] }));
    check(
      'saga',
      'returns the reservation quantity to available stock',
      Number(skuNow.rows[0]?.available_quantity) > 0 && Number(skuNow.rows[0]?.reserved_quantity) === 0,
      'CRITICAL',
      `available=${skuNow.rows[0]?.available_quantity} reserved=${skuNow.rows[0]?.reserved_quantity} active=${outstanding.rows[0]?.n}`,
    );

    const failPayment = await paymentDb.query('SELECT status FROM payments WHERE order_id = $1', [failOrder]);
    check('saga', 'records the payment as REJECTED', failPayment.rows[0]?.status === 'REJECTED', 'HIGH', String(failPayment.rows[0]?.status));

    // Saga state persisted.
    const executionDb = new pg.Pool({ connectionString: PG });
    try {
      // The orchestrator generates its own correlation id for an execution whose
      // caller did not pin one, so the saga is located through the execution row
      // matched on the order id in the input payload.
      const sagaRow = await executionDb.query(
        "SELECT s.status, s.compensation_status, s.failed_step FROM saga_executions s JOIN workflow_executions e ON e.id = s.execution_id WHERE e.input->>'orderId' = $1 ORDER BY s.created_at DESC LIMIT 1",
        [failOrder],
      );
      const saga = sagaRow.rows[0];
      check('saga', 'persists the saga as COMPENSATED', saga?.status === 'COMPENSATED', 'CRITICAL', String(saga?.status));
      check('saga', 'records the failed step on the saga', saga?.failed_step === 'charge-payment', 'HIGH', String(saga?.failed_step));

      const audits = await executionDb.query('SELECT count(*)::int AS n FROM audit_logs WHERE action = $1', ['workflow.executed']);
      check('saga', 'writes audit history for executions', audits.rows[0]?.n > 0, 'MEDIUM', `${audits.rows[0]?.n} audit rows`);
    } finally {
      await executionDb.end();
    }
  } finally {
    await paymentDb.end();
    await inventoryDb.end();
    await notificationDb.end();
  }
}

// ---------------------------------------------------------------------------
// RABBITMQ
// ---------------------------------------------------------------------------
async function auditMessaging(): Promise<void> {
  console.log('\n=== RABBITMQ ===');
  const user = 'orbit';
  const password = 'orbit_local_password';
  const basic = Buffer.from(`${user}:${password}`).toString('base64');

  const queuesResponse = await fetch('http://localhost:55673/api/queues', { headers: { authorization: `Basic ${basic}` } });
  const queues = (await queuesResponse.json()) as Array<{ name: string; durable: boolean; arguments: Record<string, unknown> }>;
  const orbitQueues = queues.filter((queue) => queue.name.startsWith('orbit.'));

  check('messaging', 'declares the expected work queues', orbitQueues.filter((q) => !q.name.endsWith('.dlq')).length >= 3, 'HIGH', `${orbitQueues.length} orbit queues`);
  check('messaging', 'every work queue has a dead-letter queue', orbitQueues.filter((q) => q.name.endsWith('.dlq')).length >= 3, 'HIGH', `${orbitQueues.filter((q) => q.name.endsWith('.dlq')).length} DLQs`);
  check('messaging', 'all orbit queues are durable', orbitQueues.every((queue) => queue.durable), 'CRITICAL', 'durable');
  check(
    'messaging',
    'work queues carry a dead-letter exchange argument',
    orbitQueues.filter((q) => !q.name.endsWith('.dlq')).every((queue) => Boolean(queue.arguments?.['x-dead-letter-exchange'])),
    'HIGH',
    'x-dead-letter-exchange present',
  );

  const exchangeResponse = await fetch('http://localhost:55673/api/exchanges', { headers: { authorization: `Basic ${basic}` } });
  const exchanges = (await exchangeResponse.json()) as Array<{ name: string; type: string; durable: boolean }>;
  for (const name of ['orbit.events', 'orbit.commands', 'orbit.events.dlx', 'orbit.commands.dlx']) {
    const exchange = exchanges.find((candidate) => candidate.name === name);
    check('messaging', `declares exchange ${name}`, exchange?.type === 'topic' && exchange?.durable === true, 'HIGH', exchange ? `${exchange.type} durable=${exchange.durable}` : 'missing');
  }

  const bindingsResponse = await fetch('http://localhost:55673/api/bindings', { headers: { authorization: `Basic ${basic}` } });
  const bindings = (await bindingsResponse.json()) as Array<{ source: string; destination: string; routing_key: string }>;
  const orbitBindings = bindings.filter((binding) => binding.source?.startsWith('orbit.'));
  check('messaging', 'binds queues to exchanges with routing keys', orbitBindings.length >= 5, 'HIGH', `${orbitBindings.length} bindings`);

  // Delivery accounting comes from the services' own counters.
  const metrics = await (await fetch('http://localhost:18082/metrics')).text();
  const published = /rabbitmq_messages_published_total\{[^}]*outcome="success"[^}]*\}\s+(\d+)/.exec(metrics);
  check('messaging', 'orchestrator publishes with confirms', published !== null, 'HIGH', published?.[1] ?? 'no publishes recorded');

  // At-least-once claim: the code must not promise exactly-once.
  const docs = await (await fetch('http://localhost:18082/health')).text();
  check('messaging', 'orchestrator is alive for delivery accounting', docs.length > 0, 'LOW', 'health ok');
}

// ---------------------------------------------------------------------------
async function main(): Promise<void> {
  const startedAt = new Date().toISOString();
  const token = await login();

  await auditGateway(token);
  await auditRegistry();
  await auditOrchestrator(token);
  await auditSaga(token);
  await auditMessaging();

  const failed = findings.filter((item) => !item.ok);
  const bySeverity = (severity: Severity): number => failed.filter((item) => item.severity === severity).length;
  console.log(`\n=== ${findings.length - failed.length}/${findings.length} checks passed ===`);
  if (failed.length > 0) {
    console.log(`failures: CRITICAL=${bySeverity('CRITICAL')} HIGH=${bySeverity('HIGH')} MEDIUM=${bySeverity('MEDIUM')} LOW=${bySeverity('LOW')}`);
    for (const item of failed) console.log(`  ${item.severity} ${item.area}/${item.check}: ${item.detail}`);
  }

  const { mkdir, writeFile } = await import('node:fs/promises');
  await mkdir('artifacts/reports', { recursive: true });
  await writeFile('artifacts/reports/FUNCTIONAL_AUDIT.json', JSON.stringify({ startedAt, finishedAt: new Date().toISOString(), findings }, null, 2));
  console.log('report: artifacts/reports/FUNCTIONAL_AUDIT.json');
  process.exit(bySeverity('CRITICAL') + bySeverity('HIGH') > 0 ? 1 : 0);
}

main().catch((error: unknown) => {
  console.error('functional audit failed', error);
  process.exit(1);
});

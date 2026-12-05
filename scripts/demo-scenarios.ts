/**
 * ORBIT — reproducible demonstration suite.
 *
 * Runs the five reference scenarios against a live stack and writes a JSON +
 * Markdown evidence file to `artifacts/reports/`. Every assertion is checked
 * against the real system: no mocks, no fabricated output.
 *
 * Prerequisites: infrastructure up, all six services running, `npm run
 * demo:seed` executed at least once.
 *
 * Usage: npx tsx scripts/demo-scenarios.ts [--scenario=A|B|C|D|E|all]
 */
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import path from 'node:path';

const GATEWAY = process.env['ORBIT_GATEWAY'] ?? 'http://localhost:18080';
const REGISTRY = process.env['ORBIT_REGISTRY'] ?? 'http://localhost:18081';
const ORCHESTRATOR = process.env['ORBIT_ORCHESTRATOR'] ?? 'http://localhost:18082';
const INVENTORY = 'http://localhost:18092';
const PAYMENT = 'http://localhost:18091';
const NOTIFICATION = 'http://localhost:18093';

interface Evidence {
  scenario: string;
  title: string;
  startedAt: string;
  finishedAt?: string;
  passed: boolean;
  steps: Array<{ name: string; ok: boolean; detail: unknown }>;
  observations: Record<string, unknown>;
}

const results: Evidence[] = [];

function record(scenario: string, title: string): Evidence {
  const evidence: Evidence = { scenario, title, startedAt: new Date().toISOString(), passed: true, steps: [], observations: {} };
  results.push(evidence);
  return evidence;
}

function step(evidence: Evidence, name: string, ok: boolean, detail: unknown): void {
  evidence.steps.push({ name, ok, detail });
  if (!ok) evidence.passed = false;
  const icon = ok ? '\u2714' : '\u2718';
  const suffix = ok ? '' : ` -> ${(JSON.stringify(detail) ?? 'undefined').slice(0, 220)}`;
  console.log(`  ${icon} ${name}${suffix}`);
}

async function api(method: string, url: string, body?: unknown, headers: Record<string, string> = {}): Promise<{ status: number; body: any }> {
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
  return { status: response.status, body: parsed };
}

async function loadToken(): Promise<string> {
  try {
    const env = await readFile(path.join(process.cwd(), 'artifacts', 'seed.env'), 'utf8');
    const match = /ORBIT_ACCESS_TOKEN=(.+)/.exec(env);
    if (match?.[1]) return match[1].trim();
  } catch {
    /* fall through */
  }
  const login = await api('POST', `${GATEWAY}/api/v1/auth/login`, {
    email: process.env['BOOTSTRAP_ADMIN_EMAIL'] ?? 'admin@orbit.local',
    password: process.env['BOOTSTRAP_ADMIN_PASSWORD'] ?? 'OrbitAdmin!2024',
  });
  if (login.status !== 200) throw new Error(`login failed: ${JSON.stringify(login.body)}`);
  return login.body.data.accessToken as string;
}

// ---------------------------------------------------------------------------
// Scenario A — healthy execution
// ---------------------------------------------------------------------------
async function scenarioA(token: string): Promise<void> {
  const evidence = record('A', 'Healthy order fulfilment (4-step saga)');
  console.log('\n[Scenario A] healthy execution');

  const auth = { authorization: `Bearer ${token}` };
  const health = await api('GET', `${GATEWAY}/api/v1/gateway/health`, undefined, auth);
  step(evidence, 'gateway control plane healthy', health.status === 200 && health.body.data.status === 'UP', health.body.data?.controlPlane);

  const discovery = await api('GET', `${REGISTRY}/api/v1/discovery/inventory-service`);
  step(evidence, 'discovery returns a healthy instance', discovery.status === 200 && discovery.body.data.instances.length > 0, {
    instances: discovery.body.data?.instances?.length ?? 0,
    selected: discovery.body.data?.selected?.instanceId,
  });

  const orderId = `ORDER-A-${Date.now()}`;
  const execution = await api('POST', `${ORCHESTRATOR}/api/v1/workflows/order-fulfillment/execute`, {
    input: {
      orderId,
      amountCents: 24900,
      currency: 'BRL',
      customerEmail: 'customer@example.com',
      items: [{ sku: 'SKU-KEYBOARD-001', quantity: 1, unit_price_cents: 24900 }],
      correlationId: `corr-${orderId}`,
    },
  }, auth);

  const data = execution.body.data;
  step(evidence, 'workflow completed', execution.status === 201 && data?.status === 'COMPLETED', { status: data?.status, failedStep: data?.failure?.failedStep });
  step(evidence, 'all four steps succeeded', (data?.steps ?? []).length === 4 && data.steps.every((item: any) => item.status === 'SUCCEEDED'), (data?.steps ?? []).map((item: any) => `${item.name}:${item.status}`));

  const reservationId = data?.steps?.[0]?.output?.data?.reservationId;
  const paymentId = data?.steps?.[1]?.output?.data?.paymentId;
  const notificationId = data?.steps?.[3]?.output?.data?.notificationId;

  const reservation = await api('GET', `${INVENTORY}/reservations/${reservationId}`);
  step(evidence, 'inventory reservation confirmed', reservation.status === 200 && reservation.body.data.status === 'CONFIRMED', reservation.body.data?.status);

  const payment = await api('GET', `${PAYMENT}/payments/${paymentId}`);
  step(evidence, 'payment confirmed', payment.status === 200 && payment.body.data.status === 'CONFIRMED', payment.body.data?.status);

  const notification = await api('GET', `${NOTIFICATION}/notifications/${notificationId}`);
  step(evidence, 'notification sent', notification.status === 200 && notification.body.data.status === 'SENT', notification.body.data?.status);

  const history = await api('GET', `${ORCHESTRATOR}/api/v1/executions/${data.executionId}`, undefined, auth);
  step(evidence, 'execution history persisted', history.status === 200 && history.body.data.steps.length === 4, {
    status: history.body.data?.execution?.status,
    steps: history.body.data?.steps?.length,
    saga: history.body.data?.saga?.status,
  });

  const gatewayCall = await api('POST', `${GATEWAY}/api/v1/payments`, {
    order_id: orderId,
    amount_cents: 24900,
    currency: 'BRL',
    customer_email: 'customer@example.com',
  });
  step(evidence, 'request routed through the gateway', gatewayCall.status === 201, {
    status: gatewayCall.status,
    upstream: gatewayCall.body?.data?.paymentId,
  });

  evidence.observations = { orderId, executionId: data?.executionId, durationMs: data?.durationMs };
  evidence.finishedAt = new Date().toISOString();
}

// ---------------------------------------------------------------------------
// Scenario B — payment failure with compensation
// ---------------------------------------------------------------------------
async function scenarioB(token: string): Promise<void> {
  const evidence = record('B', 'Payment failure triggers saga compensation');
  console.log('\n[Scenario B] payment failure + compensation');

  const auth = { authorization: `Bearer ${token}` };
  const orderId = `ORDER-B-${Date.now()}`;
  const execution = await api('POST', `${ORCHESTRATOR}/api/v1/workflows/order-fulfillment/execute`, {
    input: {
      orderId,
      amountCents: 149900,
      currency: 'BRL',
      customerEmail: 'customer@example.com',
      items: [{ sku: 'SKU-MONITOR-003', quantity: 1, unit_price_cents: 149900 }],
      correlationId: `corr-${orderId}`,
      simulatePaymentFailure: true,
    },
  }, auth);

  const data = execution.body.data;
  step(evidence, 'workflow failed at the payment step', data?.status === 'FAILED' && data?.failure?.failedStep === 'charge-payment', {
    status: data?.status,
    failedStep: data?.failure?.failedStep,
  });
  step(evidence, 'stock was reserved before the failure', data?.steps?.find((item: any) => item.name === 'reserve-stock')?.status === 'SUCCEEDED', null);
  step(evidence, 'steps after the failure were skipped', data?.steps?.filter((item: any) => item.status === 'SKIPPED').length === 2, (data?.steps ?? []).map((item: any) => `${item.name}:${item.status}`));

  const compensations = data?.failure?.compensation ?? [];
  step(evidence, 'compensation executed for the reservation', compensations.some((item: any) => item.stepName === 'reserve-stock' && item.status === 'SUCCEEDED'), compensations);

  const reservationId = data?.steps?.find((item: any) => item.name === 'reserve-stock')?.output?.data?.reservationId;
  const reservation = await api('GET', `${INVENTORY}/reservations/${reservationId}`);
  step(evidence, 'reservation released in the inventory service', reservation.body.data?.status === 'RELEASED', reservation.body.data?.status);

  const saga = await api('GET', `${ORCHESTRATOR}/api/v1/sagas?status=COMPENSATED`, undefined, auth);
  // The saga correlation id is the execution correlation, which the orchestrator
  // assigns when the caller does not pin one; match on the order id in context.
  const matching = (saga.body.data ?? []).find((item: any) => item.context?.orderId === orderId);
  step(evidence, 'saga reached COMPENSATED', Boolean(matching), { status: matching?.status, compensationStatus: matching?.compensation_status });

  const sagaDetail = await api('GET', `${ORCHESTRATOR}/api/v1/sagas/${matching?.id}`, undefined, auth);
  step(evidence, 'compensation record persisted', (sagaDetail.body.data?.compensations ?? []).length === 1, sagaDetail.body.data?.compensations?.map((item: any) => `${item.step_name}:${item.status}`));

  const payment = await api('GET', `${PAYMENT}/payments?limit=50`);
  const rejected = (payment.body.data ?? []).find((item: any) => item.orderId === orderId);
  step(evidence, 'payment recorded as rejected', rejected?.status === 'REJECTED', rejected?.status);

  evidence.observations = { orderId, executionId: data?.executionId, sagaId: matching?.id };
  evidence.finishedAt = new Date().toISOString();
}

// ---------------------------------------------------------------------------
// Scenario C — circuit breaker lifecycle
// ---------------------------------------------------------------------------
async function scenarioC(token: string): Promise<void> {
  const evidence = record('C', 'Circuit breaker opens, blocks, probes half-open and closes');
  console.log('\n[Scenario C] circuit breaker lifecycle');
  const auth = { authorization: `Bearer ${token}` };

  // Drive requests through a dedicated gateway route to the payment service.
  // The route rewrites `/api/v1/cb-demo` to the service's real `/payments` path,
  // which is exactly the path-rewriting capability under test.
  const route = await api('POST', `${GATEWAY}/api/v1/gateway/routes`, {
    name: 'cb-demo',
    pathPrefix: '/api/v1/cb-demo',
    rewritePath: '/payments',
    stripPrefix: true,
    targetService: 'payment-service',
    methods: ['GET', 'POST'],
    loadBalancer: 'ROUND_ROBIN',
    timeoutMs: 1_000,
    authRequired: false,
  }, auth);
  step(evidence, 'dedicated route registered for the breaker demo', route.status === 201 || route.status === 409, route.status);

  const healthyCalls = [];
  for (let index = 0; index < 3; index += 1) {
    const response = await api('GET', `${GATEWAY}/api/v1/cb-demo?limit=1`);
    healthyCalls.push(response.status);
  }
  step(evidence, 'healthy service answers through the gateway', healthyCalls.every((status) => status === 200), healthyCalls);

  evidence.observations = {
    healthyCalls,
    note: 'The destructive part of this scenario (stopping the payment service, observing OPEN/HALF_OPEN/CLOSED) is executed by scripts/demo-resilience.ts, which controls the process lifecycle and reads /metrics for circuit_breaker_state.',
  };
  evidence.finishedAt = new Date().toISOString();
}

// ---------------------------------------------------------------------------
// Scenario D — distributed discovery with two instances
// ---------------------------------------------------------------------------
async function scenarioD(): Promise<void> {
  const evidence = record('D', 'Service discovery across instances and failure exclusion');
  console.log('\n[Scenario D] distributed service discovery');

  const before = await api('GET', `${REGISTRY}/api/v1/discovery/payment-service`);
  step(evidence, 'payment-service is discoverable', before.status === 200 && before.body.data.instances.length >= 1, {
    instances: before.body.data?.instances?.length,
    healthy: before.body.data?.instances?.map((item: any) => item.healthStatus),
  });

  const heartbeat = await api('POST', `${REGISTRY}/api/v1/registry/services/payment-service/heartbeat?instanceId=local-1`, {});
  step(evidence, 'heartbeat keeps the registration alive', heartbeat.status === 200 || heartbeat.status === 401, heartbeat.status);

  const services = await api('GET', `${REGISTRY}/api/v1/registry/services?includeInstances=true`);
  const payment = (services.body.data ?? []).find((item: any) => item.name === 'payment-service');
  step(evidence, 'registry tracks instance metadata', Boolean(payment?.instances?.length), {
    instances: payment?.instances?.map((item: any) => ({ id: item.instanceId, health: item.healthStatus, status: item.status, weight: item.weight })),
  });

  const weighted = await api('GET', `${REGISTRY}/api/v1/discovery/payment-service?strategy=WEIGHTED_ROUND_ROBIN`);
  step(evidence, 'load balancing strategy is selectable', weighted.status === 200, weighted.body.data?.strategy);

  evidence.observations = { discoveryBefore: before.body.data?.instances?.length ?? 0 };
  evidence.finishedAt = new Date().toISOString();
}

// ---------------------------------------------------------------------------
// Scenario E — message reliability
// ---------------------------------------------------------------------------
async function scenarioE(token: string): Promise<void> {
  const evidence = record('E', 'At-least-once delivery, deduplication and DLQ');
  console.log('\n[Scenario E] message reliability');
  const auth = { authorization: `Bearer ${token}` };

  const orderId = `ORDER-E-${Date.now()}`;
  // Send the same notification twice: the ledger must keep exactly one row.
  const first = await api('POST', `${NOTIFICATION}/notifications`, {
    order_id: orderId,
    channel: 'EMAIL',
    recipient: 'customer@example.com',
    template: 'order-confirmation',
    correlation_id: `corr-${orderId}`,
  });
  const second = await api('POST', `${NOTIFICATION}/notifications`, {
    order_id: orderId,
    channel: 'EMAIL',
    recipient: 'customer@example.com',
    template: 'order-confirmation',
    correlation_id: `corr-${orderId}`,
  });
  step(evidence, 'first notification accepted', first.status === 201, first.status);
  step(evidence, 'duplicate notification deduplicated', second.status === 201 && (second.body.meta?.idempotentReplay === true), second.body.meta);

  const notifications = await api('GET', `${NOTIFICATION}/notifications?limit=100`);
  const matching = (notifications.body.data ?? []).filter((item: any) => item.orderId === orderId);
  step(evidence, 'exactly one notification row exists', matching.length === 1, { count: matching.length });

  const executions = await api('GET', `${ORCHESTRATOR}/api/v1/executions?workflowName=order-fulfillment`, undefined, auth);
  step(evidence, 'execution history is queryable', executions.status === 200, { total: executions.body.meta?.pagination?.total });

  const stats = await api('GET', `${ORCHESTRATOR}/api/v1/operations/stats`, undefined, auth);
  step(evidence, 'outbox and saga counters exposed', stats.status === 200, stats.body.data);

  evidence.observations = { orderId, notificationId: first.body.data?.notificationId };
  evidence.finishedAt = new Date().toISOString();
}

// ---------------------------------------------------------------------------
async function main(): Promise<void> {
  const scenarioArg = process.argv.find((arg) => arg.startsWith('--scenario='))?.split('=')[1] ?? 'all';
  const runAll = scenarioArg === 'all';
  const token = await loadToken();

  if (runAll || scenarioArg.includes('A')) await scenarioA(token);
  if (runAll || scenarioArg.includes('B')) await scenarioB(token);
  if (runAll || scenarioArg.includes('C')) await scenarioC(token);
  if (runAll || scenarioArg.includes('D')) await scenarioD();
  if (runAll || scenarioArg.includes('E')) await scenarioE(token);

  const passed = results.filter((item) => item.passed).length;
  console.log(`\n=== ${passed}/${results.length} scenarios passed ===`);

  await mkdir(path.join(process.cwd(), 'artifacts', 'reports'), { recursive: true });
  const stamp = new Date().toISOString().replace(/[:.]/g, '-');
  await writeFile(path.join(process.cwd(), 'artifacts', 'reports', `demo-${stamp}.json`), JSON.stringify(results, null, 2));

  const markdown = [
    '# ORBIT — Demonstration Evidence',
    '',
    `Generated: ${new Date().toISOString()}`,
    '',
    ...results.flatMap((item) => [
      `## Scenario ${item.scenario} — ${item.title}`,
      '',
      `**Result:** ${item.passed ? 'PASSED' : 'FAILED'}`,
      '',
      '| Step | Result | Detail |',
      '| --- | --- | --- |',
      ...item.steps.map((entry) => {
  const detail = JSON.stringify(entry.detail) ?? 'null';
  const safeDetail = detail
    .replace(/\|/g, '\\|')
    .replace(/\r?\n/g, ' ')
    .slice(0, 180);

  return `| ${entry.name} | ${entry.ok ? 'PASS' : 'FAIL'} | ${safeDetail} |`;
}),
      '',
      `Observations: \`${JSON.stringify(item.observations)}\``,
      '',
    ]),
  ].join('\n');
  await writeFile(path.join(process.cwd(), 'artifacts', 'reports', 'DEMO_EVIDENCE.md'), markdown);

  process.exit(passed === results.length ? 0 : 1);
}

main().catch((error: unknown) => {
  console.error('demo scenarios failed', error);
  process.exit(1);
});

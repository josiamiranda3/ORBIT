/**
 * Demo seed: creates the bootstrap admin, an API key, the gateway routes, the
 * workflow definition and registers the three microservices.
 *
 * Idempotent — running it twice does not duplicate anything.
 */
import { createHash, createHmac, randomBytes } from 'node:crypto';
import { writeFile } from 'node:fs/promises';
import path from 'node:path';
import pg from 'pg';
import { DEV_ADMIN_EMAIL, DEV_ADMIN_PASSWORD, DEV_SERVICE_AUTH_SECRET } from './dev-credentials.js';

const GATEWAY = process.env['GATEWAY_URL'] ?? 'http://localhost:18080';
const REGISTRY = process.env['REGISTRY_URL'] ?? 'http://localhost:18081';
const ORCHESTRATOR = process.env['ORCHESTRATOR_URL'] ?? 'http://localhost:18082';
const SERVICE_AUTH_SECRET = process.env['SERVICE_AUTH_SECRET'] ?? DEV_SERVICE_AUTH_SECRET;
const ADMIN_EMAIL = process.env['BOOTSTRAP_ADMIN_EMAIL'] ?? DEV_ADMIN_EMAIL;
const ADMIN_PASSWORD = process.env['BOOTSTRAP_ADMIN_PASSWORD'] ?? DEV_ADMIN_PASSWORD;

const SCRYPT = { N: 2 ** 15, r: 8, p: 1 };

// --- helpers --------------------------------------------------------------
async function hashPassword(password: string): Promise<string> {
  const { scrypt } = await import('node:crypto');
  const { promisify } = await import('node:util');
  const derive = promisify(scrypt) as (p: string, s: Buffer, k: number, o: { N: number; r: number; p: number; maxmem?: number }) => Promise<Buffer>;
  const salt = randomBytes(16);
  const derived = await derive(password, salt, 64, { ...SCRYPT, maxmem: 128 * 1024 * 1024 });
  return `scrypt$${SCRYPT.N}$${SCRYPT.r}$${SCRYPT.p}$${salt.toString('base64')}$${derived.toString('base64')}`;
}

/** Builds the HMAC service-auth header for an internal (registry) call. */
function signedHeaders(method: string, requestPath: string, body?: unknown): Record<string, string> {
  const timestamp = String(Date.now());
  const nonce = randomBytes(9).toString('base64url');
  const payload = body === undefined ? '' : JSON.stringify(body);
  const bodyHash = createHash('sha256').update(payload).digest('hex');
  const canonical = `${method.toUpperCase()}\n${requestPath}\n${timestamp}\n${nonce}\n${bodyHash}`;
  const signature = createHmac('sha256', SERVICE_AUTH_SECRET).update(canonical).digest('base64url');
  return {
    'x-service-auth': `seed-script:${timestamp}:${nonce}:${signature}`,
    'content-type': 'application/json',
  };
}

async function call(method: string, url: string, body?: unknown, headers: Record<string, string> = {}): Promise<{ status: number; body: unknown }> {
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
    /* keep raw text */
  }
  return { status: response.status, body: parsed };
}

async function main(): Promise<void> {
  const databaseUrl = process.env['ORBIT_DATABASE_URL'] ?? 'postgresql://orbit:orbit_local_password@localhost:55432/orbit';
  const pool = new pg.Pool({ connectionString: databaseUrl });

  // 1) bootstrap admin ------------------------------------------------------
  const passwordHash = await hashPassword(ADMIN_PASSWORD);
  const admin = await pool.query<{ id: string }>(
    `INSERT INTO users (email, password_hash, role, display_name)
     VALUES ($1, $2, 'ADMIN', 'ORBIT Administrator')
     ON CONFLICT (lower(email)) DO UPDATE SET password_hash = EXCLUDED.password_hash, updated_at = now()
     RETURNING id`,
    [ADMIN_EMAIL, passwordHash],
  );
  console.log(`admin ready: ${ADMIN_EMAIL} (${admin.rows[0]?.id})`);

  // 2) login and obtain an access token ------------------------------------
  const login = await call('POST', `${GATEWAY}/api/v1/auth/login`, { email: ADMIN_EMAIL, password: ADMIN_PASSWORD });
  if (login.status !== 200) throw new Error(`login failed: ${login.status} ${JSON.stringify(login.body)}`);
  const token = (login.body as { data: { accessToken: string } }).data.accessToken;
  const auth = { authorization: `Bearer ${token}` };
  console.log('access token acquired');

  // 3) API key for machine clients -----------------------------------------
  const clientId = 'demo-client';
  await call('POST', `${GATEWAY}/api/v1/clients`, { clientId, name: 'ORBIT Demo Client', kind: 'EXTERNAL', contactEmail: 'demo@orbit.local' }, auth);
  const keyResponse = await call('POST', `${GATEWAY}/api/v1/clients/${clientId}/api-keys`, { name: `demo-key-${Date.now()}`, role: 'OPERATOR', scopes: ['workflows:execute'] }, auth);
  let apiKey: string | undefined;
  if (keyResponse.status === 201) {
    apiKey = (keyResponse.body as { data: { apiKey: string } }).data.apiKey;
    console.log('api key created');
  }

  // 4) gateway routes -------------------------------------------------------
  const routes = [
    { name: 'payments', pathPrefix: '/api/v1/payments', rewritePath: '/payments', stripPrefix: true, targetService: 'payment-service', loadBalancer: 'WEIGHTED_ROUND_ROBIN', timeoutMs: 5_000, authRequired: false },
    { name: 'inventory', pathPrefix: '/api/v1/inventory', stripPrefix: true, targetService: 'inventory-service', loadBalancer: 'ROUND_ROBIN', timeoutMs: 5_000, authRequired: false },
    { name: 'notifications', pathPrefix: '/api/v1/notifications', rewritePath: '/notifications', stripPrefix: true, targetService: 'notification-service', loadBalancer: 'ROUND_ROBIN', timeoutMs: 5_000, authRequired: false },
  ];
  const existingRoutes = await call('GET', `${GATEWAY}/api/v1/gateway/routes?includeInactive=true`, undefined, auth);
  const routeIdsByName = new Map<string, string>();
  for (const item of (existingRoutes.body as { data?: Array<{ id: string; name: string }> }).data ?? []) {
    routeIdsByName.set(item.name, item.id);
  }

  for (const route of routes) {
    const payload = { ...route, methods: ['GET', 'POST', 'PUT', 'PATCH', 'DELETE'] };
    const existingId = routeIdsByName.get(route.name);
    if (existingId) {
      // PATCH in place: re-creating would collide on (prefix, service, version).
      const updated = await call('PATCH', `${GATEWAY}/api/v1/gateway/routes/${existingId}`, payload, auth);
      console.log(`route updated: ${route.name} (HTTP ${updated.status})`);
      continue;
    }
    const created = await call('POST', `${GATEWAY}/api/v1/gateway/routes`, payload, auth);
    if (created.status === 201) console.log(`route created: ${route.name}`);
    else console.log(`route ${route.name}: HTTP ${created.status} ${JSON.stringify(created.body).slice(0, 200)}`);
  }

  // 5) register the microservices ------------------------------------------
  const services = [
    { serviceName: 'payment-service', instanceId: 'payment-1', host: 'localhost', port: 18091, version: '1.0.0', weight: 1, metadata: { tier: 'core' } },
    { serviceName: 'inventory-service', instanceId: 'inventory-1', host: 'localhost', port: 18092, version: '1.0.0', weight: 2, metadata: { tier: 'core' } },
    { serviceName: 'notification-service', instanceId: 'notification-1', host: 'localhost', port: 18093, version: '1.0.0', weight: 1, metadata: { tier: 'edge' } },
  ];
  for (const service of services) {
    const requestPath = '/api/v1/registry/services';
    const registered = await call('POST', `${REGISTRY}${requestPath}`, service, signedHeaders('POST', requestPath, service));
    if (registered.status === 201) console.log(`service registered: ${service.serviceName}`);
    else console.log(`service registration ${service.serviceName}: HTTP ${registered.status} ${JSON.stringify(registered.body).slice(0, 200)}`);
  }

  // 6) workflow definition -------------------------------------------------
  const definition = buildOrderWorkflow();
  const wfResponse = await call('POST', `${ORCHESTRATOR}/api/v1/workflows`, definition, { authorization: `Bearer ${token}` });
  console.log(`workflow definition: HTTP ${wfResponse.status}`);

  await pool.end();

  const env = [
    `ORBIT_GATEWAY=${GATEWAY}`,
    `ORBIT_REGISTRY=${REGISTRY}`,
    `ORBIT_ORCHESTRATOR=${ORCHESTRATOR}`,
    `ORBIT_ACCESS_TOKEN=${token}`,
    `ORBIT_API_KEY=${apiKey ?? ''}`,
    `ORBIT_ADMIN_EMAIL=${ADMIN_EMAIL}`,
    `ORBIT_ADMIN_PASSWORD=${ADMIN_PASSWORD}`,
  ].join('\n');
  await writeFile(path.join(process.cwd(), 'artifacts', 'seed.env'), `${env}\n`);
  console.log('seed complete (artifacts/seed.env written)');
}

/**
 * Order workflow — the reference saga scenario:
 *   reserve stock -> charge payment -> confirm stock -> notify
 * Compensation of the payment (refund) and the reservation (release) happens
 * automatically when a downstream step fails.
 */
function buildOrderWorkflow(): Record<string, unknown> {
  return {
    name: 'order-fulfillment',
    version: 2,
    description: 'Reference saga: reserve stock, charge payment, confirm reservation, notify customer.',
    timeoutMs: 60_000,
    concurrency: 4,
    steps: [
      {
        name: 'reserve-stock',
        type: 'SERVICE_CALL',
        service: 'inventory-service',
        operation: 'reserve-stock',
        path: '/reservations',
        method: 'POST',
        dependsOn: [],
        input: {
          order_id: { $ref: '$.input.orderId' },
          correlation_id: { $ref: '$.input.correlationId' },
          items: { $ref: '$.input.items' },
        },
        timeoutMs: 5_000,
        retry: { maxAttempts: 2, initialDelayMs: 100, maxDelayMs: 1_000, backoffMultiplier: 2, jitter: true },
        sagaParticipant: true,
        compensation: {
          service: 'inventory-service',
          operation: 'release-reservation',
          path: '/internal/v1/inventory/compensate',
          method: 'POST',
          idempotent: true,
        },
        onFailure: 'COMPENSATE',
      },
      {
        name: 'charge-payment',
        type: 'SERVICE_CALL',
        service: 'payment-service',
        operation: 'charge-payment',
        path: '/payments',
        method: 'POST',
        dependsOn: ['reserve-stock'],
        input: {
          order_id: { $ref: '$.input.orderId' },
          amount_cents: { $ref: '$.input.amountCents' },
          currency: { $ref: '$.input.currency' },
          customer_email: { $ref: '$.input.customerEmail' },
          items: { $ref: '$.input.items' },
          simulate_failure: { $ref: '$.input.simulatePaymentFailure' },
          correlation_id: { $ref: '$.input.correlationId' },
        },
        timeoutMs: 5_000,
        retry: { maxAttempts: 1, initialDelayMs: 100, maxDelayMs: 500, backoffMultiplier: 2, jitter: true },
        // A confirmed payment completes the step; a rejection is a business
        // failure that must trigger compensation (Scenario B).
        expect: { ref: '$.steps.charge-payment.output.data.status', op: 'eq', value: 'CONFIRMED' },
        sagaParticipant: true,
        compensation: {
          service: 'payment-service',
          operation: 'refund-payment',
          path: '/internal/v1/payment/compensate',
          method: 'POST',
          idempotent: true,
        },
        onFailure: 'COMPENSATE',
      },
      {
        name: 'confirm-reservation',
        type: 'SERVICE_CALL',
        service: 'inventory-service',
        operation: 'confirm-reservation',
        path: '/reservations/{reservationId}/confirm',
        method: 'POST',
        dependsOn: ['charge-payment'],
        input: {
          reservationId: { $ref: '$.steps.reserve-stock.output.data.reservationId' },
          correlation_id: { $ref: '$.input.correlationId' },
        },
        timeoutMs: 5_000,
        retry: { maxAttempts: 2, initialDelayMs: 100, maxDelayMs: 1_000, backoffMultiplier: 2, jitter: true },
        sagaParticipant: true,
        compensation: {
          service: 'inventory-service',
          operation: 'release-reservation',
          path: '/internal/v1/inventory/compensate',
          method: 'POST',
          idempotent: true,
        },
        onFailure: 'COMPENSATE',
      },
      {
        name: 'notify-customer',
        type: 'SERVICE_CALL',
        service: 'notification-service',
        operation: 'send-notification',
        path: '/notifications',
        method: 'POST',
        dependsOn: ['confirm-reservation'],
        input: {
          order_id: { $ref: '$.input.orderId' },
          recipient: { $ref: '$.input.customerEmail' },
          template: 'order-confirmation',
          correlation_id: { $ref: '$.input.correlationId' },
        },
        timeoutMs: 5_000,
        retry: { maxAttempts: 3, initialDelayMs: 100, maxDelayMs: 2_000, backoffMultiplier: 2, jitter: true },
        // Notifications are non-reversible side effects: no compensation.
        onFailure: 'CONTINUE',
        required: false,
      },
    ],
  };
}

main().catch((error: unknown) => {
  console.error('seed failed', error);
  process.exit(1);
});

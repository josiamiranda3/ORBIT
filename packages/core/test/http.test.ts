import { afterEach, describe, expect, it, vi } from 'vitest';
import http from 'node:http';
import type { Request as ExpressRequest, Response as ExpressResponse } from 'express';
import type { AddressInfo } from 'node:net';
import express from 'express';
import {
  HealthRegistry,
  Lifecycle,
  Metrics,
  ServiceAuthenticator,
  asyncHandler,
  authenticateRequest,
  buildPaginationMeta,
  errorHandler,
  notFoundHandler,
  parsePagination,
  requestContextMiddleware,
  sendCreated,
  sendNoContent,
  sendPaginated,
  sendSuccess,
  createLogger,
  requirePermission,
  type JwtConfig,
} from '../src/index.js';

const logger = createLogger({ serviceName: 'core-http-test', instanceId: 'i', level: 'silent' });

// ---------------------------------------------------------------------------
// Metrics
// ---------------------------------------------------------------------------
describe('Metrics', () => {
  const metrics = new Metrics({ serviceName: 'metrics-test', instanceId: 'i', defaultMetrics: false });

  it('exposes every metric required by the observability contract', async () => {
    const rendered = await metrics.render();
    for (const name of [
      'gateway_requests_total',
      'gateway_request_duration_seconds',
      'service_health_status',
      'service_request_errors_total',
      'circuit_breaker_state',
      'workflow_executions_total',
      'workflow_execution_duration_seconds',
      'saga_compensations_total',
      'rabbitmq_messages_published_total',
      'rabbitmq_messages_consumed_total',
      'service_instances_registered',
      'orchestrator_active_workflows',
    ]) {
      expect(rendered).toContain(name);
    }
  });

  it('records HTTP observations with bounded labels only', async () => {
    metrics.observeHttpRequest({ service: 'svc', method: 'GET', route: '/api/v1/payments', status: 200, durationMs: 12 });
    const rendered = await metrics.render();
    expect(rendered).toContain('orbit_http_requests_total');
    expect(rendered).toContain('route="/api/v1/payments"');
  });

  it('encodes circuit breaker state as a gauge', async () => {
    metrics.observeCircuitState('payment-service', 'OPEN');
    let rendered = await metrics.render();
    expect(rendered).toMatch(/circuit_breaker_state\{[^}]*target="payment-service"[^}]*\}\s+2/);
    metrics.observeCircuitState('payment-service', 'HALF_OPEN');
    rendered = await metrics.render();
    expect(rendered).toMatch(/circuit_breaker_state\{[^}]*target="payment-service"[^}]*\}\s+1/);
    metrics.observeCircuitState('payment-service', 'CLOSED');
    rendered = await metrics.render();
    expect(rendered).toMatch(/circuit_breaker_state\{[^}]*target="payment-service"[^}]*\}\s+0/);
  });

  it('reports its content type for /metrics', () => {
    expect(metrics.contentType()).toContain('text/plain');
  });
});

// ---------------------------------------------------------------------------
// Health registry
// ---------------------------------------------------------------------------
describe('HealthRegistry', () => {
  it('reports liveness without touching dependencies', () => {
    const health = new HealthRegistry('gateway');
    const liveness = health.liveness();
    expect(liveness.status).toBe('UP');
    expect(liveness.component).toBe('gateway');
    expect(liveness.uptimeSeconds).toBeGreaterThanOrEqual(0);
  });

  it('is READY when every dependency is up', async () => {
    const health = new HealthRegistry('gateway');
    health.register({ name: 'postgresql', critical: true, check: async () => ({ status: 'UP', latencyMs: 1 }) });
    health.register({ name: 'redis', critical: false, check: async () => ({ status: 'UP', latencyMs: 1 }) });
    const report = await health.readiness();
    expect(report.ready).toBe(true);
    expect(report.status).toBe('READY');
  });

  it('is NOT_READY when a critical dependency is down', async () => {
    const health = new HealthRegistry('gateway');
    health.register({ name: 'postgresql', critical: true, check: async () => ({ status: 'DOWN', latencyMs: 5 }) });
    const report = await health.readiness();
    expect(report.ready).toBe(false);
    expect(report.status).toBe('NOT_READY');
  });

  it('is DEGRADED when only a non-critical dependency is down', async () => {
    const health = new HealthRegistry('gateway');
    health.register({ name: 'postgresql', critical: true, check: async () => ({ status: 'UP', latencyMs: 1 }) });
    health.register({ name: 'redis', critical: false, check: async () => ({ status: 'DOWN', latencyMs: 1 }) });
    const report = await health.readiness();
    expect(report.ready).toBe(true);
    expect(report.status).toBe('DEGRADED');
  });

  it('times out a hung health check instead of blocking readiness', async () => {
    const health = new HealthRegistry('gateway');
    health.register({
      name: 'slow',
      critical: true,
      timeoutMs: 30,
      check: () => new Promise((resolve) => setTimeout(() => resolve({ status: 'UP', latencyMs: 1 }), 5_000)),
    });
    const report = await health.readiness();
    expect(report.dependencies['slow']?.status).toBe('DOWN');
    expect(report.ready).toBe(false);
  });

  it('converts a thrown check into DOWN', async () => {
    const health = new HealthRegistry('gateway');
    health.register({
      name: 'broken',
      critical: true,
      check: async () => {
        throw new Error('boom');
      },
    });
    const report = await health.readiness();
    expect(report.dependencies['broken']?.status).toBe('DOWN');
  });
});

// ---------------------------------------------------------------------------
// Lifecycle
// ---------------------------------------------------------------------------
describe('Lifecycle', () => {
  it('runs shutdown tasks in reverse registration order', async () => {
    const order: string[] = [];
    const lifecycle = new Lifecycle(logger, 1_000);
    lifecycle.register({ name: 'first', run: async () => { order.push('first'); } });
    lifecycle.register({ name: 'second', run: async () => { order.push('second'); } });

    const exit = vi.spyOn(process, 'exit').mockImplementation((() => undefined) as never);
    await lifecycle.shutdown('test');
    expect(order).toEqual(['second', 'first']);
    expect(exit).toHaveBeenCalledWith(0);
    exit.mockRestore();
  });

  it('continues shutting down when a task throws', async () => {
    const ran: string[] = [];
    const lifecycle = new Lifecycle(logger, 1_000);
    lifecycle.register({ name: 'bad', run: async () => { throw new Error('boom'); } });
    lifecycle.register({ name: 'good', run: async () => { ran.push('good'); } });

    const exit = vi.spyOn(process, 'exit').mockImplementation((() => undefined) as never);
    await lifecycle.shutdown('test');
    expect(ran).toEqual(['good']);
    exit.mockRestore();
  });

  it('is idempotent for repeated shutdown signals', async () => {
    const lifecycle = new Lifecycle(logger, 1_000);
    const run = vi.fn(async () => undefined);
    lifecycle.register({ name: 'once', run });
    const exit = vi.spyOn(process, 'exit').mockImplementation((() => undefined) as never);
    await lifecycle.shutdown('first');
    await lifecycle.shutdown('second');
    expect(run).toHaveBeenCalledTimes(1);
    exit.mockRestore();
  });
});

// ---------------------------------------------------------------------------
// Express helpers + middleware
// ---------------------------------------------------------------------------
interface TestServer {
  url: string;
  close: () => Promise<void>;
}

async function startServer(app: express.Express): Promise<TestServer> {
  const server = http.createServer(app);
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const address = server.address() as AddressInfo;
  return {
    url: `http://127.0.0.1:${address.port}`,
    close: () => new Promise<void>((resolve) => server.close(() => resolve())),
  };
}

const running: TestServer[] = [];

afterEach(async () => {
  await Promise.all(running.splice(0).map((server) => server.close()));
});

function buildApp(): express.Express {
  const app = express();
  app.use(express.json());
  app.use(requestContextMiddleware({ serviceName: 'test', instanceId: 'i', logger }));

  app.get(
    '/ok',
    asyncHandler(async (_req: ExpressRequest, res: ExpressResponse) => {
      sendSuccess(res, { hello: 'world' }, 200, { custom: 'meta' });
    }),
  );
  app.get(
    '/created',
    asyncHandler(async (_req: ExpressRequest, res: ExpressResponse) => {
      sendCreated(res, { id: 'x' }, '/resources/x');
    }),
  );
  app.get(
    '/paginated',
    asyncHandler(async (req: ExpressRequest, res: ExpressResponse) => {
      const pagination = parsePagination(req.query as Record<string, unknown>);
      sendPaginated(res, [{ id: 1 }], buildPaginationMeta(pagination.page, pagination.pageSize, 1));
    }),
  );
  app.delete(
    '/empty',
    asyncHandler(async (_req: ExpressRequest, res: ExpressResponse) => {
      sendNoContent(res);
    }),
  );
  app.get(
    '/throws',
    asyncHandler(async (_req: ExpressRequest, _res: ExpressResponse) => {
      const { NotFoundError } = await import('../src/index.js');
      throw new NotFoundError('Widget', 'WIDGET_NOT_FOUND');
    }),
  );
  app.get(
    '/explodes',
    asyncHandler(async (_req: ExpressRequest, _res: ExpressResponse) => {
      throw new Error('unexpected internal failure with a secret');
    }),
  );
  app.get('/health', (_req, res) => {
    sendSuccess(res, { status: 'UP' });
  });
  app.use(notFoundHandler());
  app.use(errorHandler(logger));
  return app;
}

describe('HTTP envelope', () => {
  it('wraps a success response with data and meta', async () => {
    const server = await startServer(buildApp());
    running.push(server);
    const response = await fetch(`${server.url}/ok`, { headers: { 'x-request-id': 'req-1' } });
    const body = (await response.json()) as { data: unknown; meta: { requestId: string; custom: string } };
    expect(response.status).toBe(200);
    expect(body.data).toEqual({ hello: 'world' });
    expect(body.meta.requestId).toBe('req-1');
    expect(body.meta.custom).toBe('meta');
    expect(response.headers.get('x-request-id')).toBe('req-1');
  });

  it('returns 201 with a Location header', async () => {
    const server = await startServer(buildApp());
    running.push(server);
    const response = await fetch(`${server.url}/created`);
    expect(response.status).toBe(201);
    expect(response.headers.get('location')).toBe('/resources/x');
  });

  it('returns paginated metadata', async () => {
    const server = await startServer(buildApp());
    running.push(server);
    const response = await fetch(`${server.url}/paginated?page=2&pageSize=5`);
    const body = (await response.json()) as { meta: { pagination: { page: number; pageSize: number; total: number } } };
    expect(body.meta.pagination.page).toBe(2);
    expect(body.meta.pagination.pageSize).toBe(5);
    expect(body.meta.pagination.total).toBe(1);
  });

  it('returns 204 without a body', async () => {
    const server = await startServer(buildApp());
    running.push(server);
    const response = await fetch(`${server.url}/empty`, { method: 'DELETE' });
    expect(response.status).toBe(204);
    expect(await response.text()).toBe('');
  });

  it('maps a domain error to its status and code', async () => {
    const server = await startServer(buildApp());
    running.push(server);
    const response = await fetch(`${server.url}/throws`);
    const body = (await response.json()) as { error: { code: string; message: string } };
    expect(response.status).toBe(404);
    expect(body.error.code).toBe('WIDGET_NOT_FOUND');
  });

  it('never leaks an internal error message to the client', async () => {
    const server = await startServer(buildApp());
    running.push(server);
    const response = await fetch(`${server.url}/explodes`);
    const body = (await response.json()) as { error: { code: string; message: string } };
    expect(response.status).toBe(500);
    expect(body.error.code).toBe('INTERNAL_ERROR');
    expect(body.error.message).toBe('Internal server error');
    expect(JSON.stringify(body)).not.toContain('secret');
  });

  it('answers an unknown route with the standard error envelope', async () => {
    const server = await startServer(buildApp());
    running.push(server);
    const response = await fetch(`${server.url}/does-not-exist`);
    const body = (await response.json()) as { error: { code: string } };
    expect(response.status).toBe(404);
    expect(body.error.code).toBe('ROUTE_NOT_FOUND');
  });

  it('generates a correlation id when the caller does not supply one', async () => {
    const server = await startServer(buildApp());
    running.push(server);
    const response = await fetch(`${server.url}/ok`);
    expect(response.headers.get('x-correlation-id')).toMatch(/^[0-9a-f-]{36}$/);
  });

  it('rejects an unsafe request id and replaces it', async () => {
    const server = await startServer(buildApp());
    running.push(server);
    const response = await fetch(`${server.url}/ok`, { headers: { 'x-request-id': 'bad id with spaces\n' } });
    const id = response.headers.get('x-request-id') ?? '';
    expect(id).not.toContain(' ');
    expect(id).toMatch(/^[0-9a-f-]{36}$/);
  });
});

// ---------------------------------------------------------------------------
// Auth middleware
// ---------------------------------------------------------------------------
describe('Node auth middleware', () => {
  const jwt: JwtConfig = { secret: 'q'.repeat(40), issuer: 'orbit', audience: 'orbit-api', accessTtlSeconds: 900, refreshTtlSeconds: 3_600 };
  const authenticator = new ServiceAuthenticator({ secret: 'r'.repeat(40) });

  function authApp(): express.Express {
    const app = express();
    app.use(express.json());
    app.use(authenticateRequest({ jwt, serviceAuthenticator: authenticator }));
    app.get('/read', requirePermission('workflows:read'), (req: ExpressRequest, res: ExpressResponse) => {
      sendSuccess(res, { as: req.principal?.id });
    });
    app.get('/execute', requirePermission('workflows:execute'), (_req, res) => {
      sendSuccess(res, { ok: true });
    });
    app.get('/whoami', (req, res) => {
      sendSuccess(res, { principal: req.principal ?? null });
    });
    app.use(errorHandler(logger));
    return app;
  }

  it('accepts a valid bearer token', async () => {
    const server = await startServer(authApp());
    running.push(server);
    const { issueAccessToken } = await import('../src/index.js');
    const token = issueAccessToken(jwt, { subject: 'user-1', role: 'OPERATOR', type: 'user' }).token;
    const response = await fetch(`${server.url}/read`, { headers: { authorization: `Bearer ${token}` } });
    expect(response.status).toBe(200);
    expect((await response.json() as { data: { as: string } }).data.as).toBe('user-1');
  });

  it('rejects a forgotten token on a protected route', async () => {
    const server = await startServer(authApp());
    running.push(server);
    const response = await fetch(`${server.url}/read`);
    expect(response.status).toBe(401);
  });

  it('rejects an invalid token', async () => {
    const server = await startServer(authApp());
    running.push(server);
    const response = await fetch(`${server.url}/read`, { headers: { authorization: 'Bearer not-a-jwt' } });
    expect(response.status).toBe(401);
  });

  it('enforces RBAC on the route permission', async () => {
    const server = await startServer(authApp());
    running.push(server);
    const { issueAccessToken } = await import('../src/index.js');
    const viewer = issueAccessToken(jwt, { subject: 'v', role: 'VIEWER', type: 'user' }).token;
    const response = await fetch(`${server.url}/execute`, { headers: { authorization: `Bearer ${viewer}` } });
    expect(response.status).toBe(403);
    expect((await response.json() as { error: { code: string } }).error.code).toBe('FORBIDDEN');
  });

  it('accepts a signed internal request', async () => {
    const server = await startServer(authApp());
    running.push(server);
    const header = authenticator.signRequest('inventory-service', { method: 'GET', path: '/whoami' });
    const response = await fetch(`${server.url}/whoami`, { headers: { 'x-service-auth': header } });
    expect(response.status).toBe(200);
    const body = (await response.json()) as { data: { principal: { id: string; type: string } } };
    expect(body.data.principal.id).toBe('inventory-service');
    expect(body.data.principal.type).toBe('service');
  });

  it('rejects a tampered internal signature', async () => {
    const server = await startServer(authApp());
    running.push(server);
    const header = authenticator.signRequest('svc', { method: 'GET', path: '/whoami' });
    const response = await fetch(`${server.url}/whoami`, { headers: { 'x-service-auth': `${header.slice(0, -4)}xxxx` } });
    expect(response.status).toBe(401);
  });

  it('verifies the signature against the raw body, not a re-serialisation', async () => {
    const server = await startServer(authApp());
    running.push(server);
    // A body with unusual spacing: re-serialising it would change the bytes.
    const rawBody = '{ "amount" :  10 }';
    const header = authenticator.signRequest('svc', { method: 'POST', path: '/echo', body: rawBody });
    const app = express();
    const { captureRawBody } = await import('../src/index.js');
    app.use(express.json({ verify: captureRawBody }));
    app.use(authenticateRequest({ jwt, serviceAuthenticator: authenticator }));
    app.post('/echo', (_req: ExpressRequest, res: ExpressResponse) => sendSuccess(res, { ok: true }));
    app.use(errorHandler(logger));
    const echoServer = await startServer(app);
    running.push(echoServer);

    const response = await fetch(`${echoServer.url}/echo`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'x-service-auth': header },
      body: rawBody,
    });
    expect(response.status).toBe(200);
  });
});

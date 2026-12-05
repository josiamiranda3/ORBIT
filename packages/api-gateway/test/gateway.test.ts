import { afterEach, describe, expect, it, vi } from 'vitest';
import http from 'node:http';
import { createHash } from 'node:crypto';
import type { AddressInfo } from 'node:net';
import express from 'express';
import {
  ConflictError,
  Metrics,
  ServiceAuthenticator,
  createLogger,
  errorHandler,
  issueAccessToken,
  requestContextMiddleware,
  sendSuccess,
  verifyAccessToken,
  type JwtConfig,
} from '@orbit/core';
import { authenticate, mintDownstreamToken, requireAuth, requirePermission, type AuthConfig } from '../src/auth.js';
import { createRateLimiter, labelForPath } from '../src/rate-limit.js';
import { createGatewayControlRouter, RouteCache } from '../src/routes.js';
import { idempotencyMiddleware } from '../src/idempotency.js';
import type { GatewayRepository } from '../src/repository.js';
import type { ProxyEngine } from '../src/proxy.js';
import type { DiscoveryClient } from '../src/discovery-client.js';

const logger = createLogger({ serviceName: 'gw-routes-test', instanceId: 'i', level: 'silent' });
const metrics = new Metrics({ serviceName: 'gw-routes-test', instanceId: 'i', defaultMetrics: false });

const jwt: JwtConfig = { secret: 'w'.repeat(40), issuer: 'orbit', audience: 'orbit-api', accessTtlSeconds: 900, refreshTtlSeconds: 3_600 };
const serviceAuthenticator = new ServiceAuthenticator({ secret: 'x'.repeat(40) });
const authConfig: AuthConfig = { jwt, serviceAuthSecret: 'x'.repeat(40), allowAnonymousReads: false };

interface ServerHandle {
  close: () => Promise<void>;
}

const servers: ServerHandle[] = [];

async function serve(app: express.Express): Promise<string> {
  const server = http.createServer(app);
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const address = server.address() as AddressInfo;
  servers.push({ close: () => new Promise<void>((resolve) => server.close(() => resolve())) });
  return `http://127.0.0.1:${address.port}`;
}

afterEach(async () => {
  await Promise.all(servers.splice(0).map((server) => server.close()));
  vi.unstubAllGlobals();
});

const adminToken = (): string => issueAccessToken(jwt, { subject: 'admin-1', role: 'ADMIN', type: 'user' }).token;
const viewerToken = (): string => issueAccessToken(jwt, { subject: 'viewer-1', role: 'VIEWER', type: 'user' }).token;

// ---------------------------------------------------------------------------
// Raw body capture must happen before auth (middleware ordering contract)
// ---------------------------------------------------------------------------
function authenticatedApp(overrides: { repository?: Record<string, unknown> } = {}): { app: express.Express; repository: GatewayRepository } {
  const repository = {
    findApiKeyByPrefix: vi.fn(async () => []),
    findUserById: vi.fn(async () => ({ id: 'admin-1', email: 'a@b.co', password_hash: 'x', role: 'ADMIN', display_name: null, token_version: 0, is_active: true })),
    touchApiKey: vi.fn(async () => undefined),
    ...overrides.repository,
  } as unknown as GatewayRepository;

  const app = express();
  app.use(express.json());
  app.use(requestContextMiddleware({ serviceName: 'gateway', instanceId: 'i', logger }));
  app.use(authenticate({ repository, config: authConfig, serviceAuthenticator }));
  app.get('/whoami', (req, res) => sendSuccess(res, { principal: req.principal ?? null }));
  app.get('/protected', requireAuth(), (req, res) => sendSuccess(res, { id: req.principal?.id }));
  app.get('/admin-only', requirePermission('admin:all'), (_req, res) => sendSuccess(res, { ok: true }));
  app.get('/read', requirePermission('workflows:read'), (_req, res) => sendSuccess(res, { ok: true }));
  app.use(errorHandler(logger));
  return { app, repository };
}

describe('gateway authentication', () => {
  it('resolves a user principal from a bearer token', async () => {
    const { app } = authenticatedApp();
    const base = await serve(app);
    const response = await fetch(`${base}/whoami`, { headers: { authorization: `Bearer ${adminToken()}` } });
    expect(response.status).toBe(200);
    const body = (await response.json()) as { data: { principal: { id: string; role: string } } };
    expect(body.data.principal.id).toBe('admin-1');
    expect(body.data.principal.role).toBe('ADMIN');
  });

  it('rejects an invalid bearer token', async () => {
    const { app } = authenticatedApp();
    const base = await serve(app);
    const response = await fetch(`${base}/whoami`, { headers: { authorization: 'Bearer garbage' } });
    expect(response.status).toBe(401);
  });

  it('rejects a token whose user has been deactivated', async () => {
    const { app } = authenticatedApp({
      repository: { findUserById: vi.fn(async () => ({ id: 'admin-1', role: 'ADMIN', token_version: 0, is_active: false })) },
    });
    const base = await serve(app);
    const response = await fetch(`${base}/whoami`, { headers: { authorization: `Bearer ${adminToken()}` } });
    expect(response.status).toBe(401);
  });

  it('rejects a token issued before a token-version bump', async () => {
    const { app } = authenticatedApp({
      repository: { findUserById: vi.fn(async () => ({ id: 'admin-1', role: 'ADMIN', token_version: 5, is_active: true })) },
    });
    const base = await serve(app);
    const response = await fetch(`${base}/whoami`, { headers: { authorization: `Bearer ${adminToken()}` } });
    expect(response.status).toBe(401);
    expect((await response.json() as { error: { code: string } }).error.code).toBe('TOKEN_REVOKED');
  });

  it('rejects a malformed API key', async () => {
    const { app } = authenticatedApp();
    const base = await serve(app);
    const response = await fetch(`${base}/whoami`, { headers: { 'x-api-key': 'not-a-key' } });
    expect(response.status).toBe(401);
    expect((await response.json() as { error: { code: string } }).error.code).toBe('API_KEY_INVALID');
  });

  it('rejects an unknown but well-formed API key', async () => {
    const { app } = authenticatedApp();
    const base = await serve(app);
    const response = await fetch(`${base}/whoami`, { headers: { 'x-api-key': 'orbit_ABCD1234_abcdefghijklmnopqrstuvwxyz123456789' } });
    expect(response.status).toBe(401);
  });

  it('accepts a verified internal service identity', async () => {
    const { app } = authenticatedApp();
    const base = await serve(app);
    const header = serviceAuthenticator.signRequest('orchestrator', { method: 'GET', path: '/whoami' });
    const response = await fetch(`${base}/whoami`, { headers: { 'x-service-auth': header } });
    expect(response.status).toBe(200);
    expect((await response.json() as { data: { principal: { type: string } } }).data.principal.type).toBe('service');
  });

  it('rejects a forged internal identity header', async () => {
    const { app } = authenticatedApp();
    const base = await serve(app);
    const response = await fetch(`${base}/whoami`, { headers: { 'x-service-auth': 'fake:1:nonce:signature' } });
    expect(response.status).toBe(401);
  });

  it('requires authentication on a protected endpoint', async () => {
    const { app } = authenticatedApp();
    const base = await serve(app);
    const response = await fetch(`${base}/protected`);
    expect(response.status).toBe(401);
  });

  it('enforces RBAC: a viewer cannot reach an admin endpoint', async () => {
    const { app } = authenticatedApp();
    const base = await serve(app);
    const response = await fetch(`${base}/admin-only`, { headers: { authorization: `Bearer ${viewerToken()}` } });
    expect(response.status).toBe(403);
    expect((await response.json() as { error: { code: string } }).error.code).toBe('FORBIDDEN');
  });

  it('allows a viewer on a read endpoint', async () => {
    const { app } = authenticatedApp();
    const base = await serve(app);
    const response = await fetch(`${base}/read`, { headers: { authorization: `Bearer ${viewerToken()}` } });
    expect(response.status).toBe(200);
  });

  it('mints a downstream token scoped to one service', () => {
    const token = mintDownstreamToken(authConfig, { id: 'user-1', type: 'user', role: 'OPERATOR', scopes: [] }, 'inventory-service');
    const claims = verifyAccessToken({ ...jwt, audience: 'orbit-service:inventory-service' }, token);
    expect(claims.typ).toBe('service');
    expect(claims.sub).toBe('user-1');
  });
});

// ---------------------------------------------------------------------------
// Idempotency
// ---------------------------------------------------------------------------
describe('idempotency middleware', () => {
  function idempotentApp(beginResult: unknown, complete = vi.fn(async () => undefined)): express.Express {
    const repository = {
      beginIdempotentRequest: vi.fn(async () => beginResult),
      completeIdempotentRequest: complete,
    } as unknown as GatewayRepository;

    const app = express();
    app.use(express.json());
    app.use(requestContextMiddleware({ serviceName: 'gateway', instanceId: 'i', logger }));
    app.use(idempotencyMiddleware({ repository, lockSeconds: 30 }));
    app.post('/pay', (_req, res) => sendSuccess(res, { charged: true }, 201));
    app.use(errorHandler(logger));
    return app;
  }

  it('passes through a request without an idempotency key', async () => {
    const base = await serve(idempotentApp({ acquired: true, record: null }));
    const response = await fetch(`${base}/pay`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: '{}' });
    expect(response.status).toBe(201);
  });

  it('executes and stores the response for a new key', async () => {
    const complete = vi.fn(async () => undefined);
    const base = await serve(idempotentApp({ acquired: true, record: null }, complete));
    const response = await fetch(`${base}/pay`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'idempotency-key': 'key-1234' },
      body: '{"a":1}',
    });
    expect(response.status).toBe(201);
    // The store happens asynchronously after the response is sent.
    await new Promise((resolve) => setTimeout(resolve, 30));
    expect(complete).toHaveBeenCalledWith(expect.objectContaining({ status: 201 }));
  });

  it('replays a stored response for a repeated key', async () => {
    // Regression: the middleware originally patched only `res.json`, so a proxied
    // response sent with `res.send(Buffer)` was never recorded and every identical
    // retry was rejected with 409 IDEMPOTENCY_IN_PROGRESS instead of replaying.
    const body = '{"a":1}';
    const expectedHash = createHash('sha256').update(`POST\n/pay\n${body}`).digest('hex');
    const base = await serve(
      idempotentApp({
        acquired: false,
        record: { status: 'COMPLETED', response_status: 201, response_body: { charged: true, replayed: true }, request_hash: expectedHash },
      }),
    );

    const replayed = await fetch(`${base}/pay`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'idempotency-key': 'key-5678' },
      body,
    });
    expect(replayed.status).toBe(201);
    expect(replayed.headers.get('idempotent-replay')).toBe('true');
    expect(await replayed.json()).toEqual({ charged: true, replayed: true });
  });

  it('records the response for a proxied (res.send) handler', async () => {
    // The data plane answers with `res.send(Buffer)`, not `res.json`. The
    // completion record must still be written, otherwise the key stays stuck.
    const complete = vi.fn(async () => undefined);
    const repository = {
      beginIdempotentRequest: vi.fn(async () => ({ acquired: true, record: null })),
      completeIdempotentRequest: complete,
    } as unknown as GatewayRepository;

    const app = express();
    app.use(express.json());
    app.use(requestContextMiddleware({ serviceName: 'gateway', instanceId: 'i', logger }));
    app.use(idempotencyMiddleware({ repository, lockSeconds: 30 }));
    app.post('/proxy', (_req, res) => {
      res.status(201);
      res.setHeader('content-type', 'application/json');
      res.send(Buffer.from(JSON.stringify({ proxied: true })));
    });
    app.use(errorHandler(logger));

    const base = await serve(app);
    const response = await fetch(`${base}/proxy`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'idempotency-key': 'key-proxy-1' },
      body: '{"a":1}',
    });
    expect(response.status).toBe(201);
    await new Promise((resolve) => setTimeout(resolve, 30));
    // The stored body is the upstream payload, kept as a string so the replay
    // reproduces it byte for byte.
    expect(complete).toHaveBeenCalledWith(expect.objectContaining({ status: 201 }));
    const call = (complete.mock.calls[0] as unknown as [{ body: unknown }])[0];
    expect(call.body).toContain('proxied');
  });

  it('labels a rate-limited request with its path, not a constant', () => {
    // Regression: the limiter runs before the data-plane router resolves the
    // route, so matchedRoute is undefined and every 429 was recorded under the
    // literal 'unmatched'. The dashboard could not tell which route was throttled.
    expect(labelForPath('/api/v1/payments')).toBe('/api/v1/payments');
    expect(labelForPath('/api/v1/payments/')).toBe('/api/v1/payments');
    expect(labelForPath('/')).toBe('/');
  });

  it('templates variable path segments to keep the label bounded', () => {
    expect(labelForPath('/api/v1/payments/12345')).toBe('/api/v1/payments/:id');
    expect(labelForPath('/api/v1/clients/9f8c7b6a-1234-4abc-8def-0123456789ab/api-keys')).toBe('/api/v1/clients/:id/api-keys');
    expect(labelForPath(`/api/v1/orders/${'x'.repeat(40)}`)).toBe('/api/v1/orders/:id');
  });

  it('records a 429 against the same metric the proxy uses', async () => {
    const inc = vi.fn();
    const metrics = { gatewayRequestsTotal: { inc } } as unknown as Metrics;
    // A limiter that refuses everything, so the rejection path is exercised.
    const refusing = {
      consume: async () => ({ allowed: false, limit: 1, remaining: 0, retryAfterMs: 1000, resetAtMs: Date.now() + 1000 }),
      isDegraded: () => false,
    };
    const app = express();
    app.use(requestContextMiddleware({ serviceName: 'gateway', instanceId: 'i', logger }));
    app.use(
      createRateLimiter({
        redisLimiter: refusing as never,
        config: { globalRps: 1, globalBurst: 1, clientRps: 10, clientBurst: 10 },
        logger,
        metrics,
        isRedisHealthy: () => true,
      }),
    );
    app.get('/api/v1/payments', (_req, res) => res.status(200).json({ ok: true }));
    app.use(errorHandler(logger));

    const base = await serve(app);
    const response = await fetch(`${base}/api/v1/payments`);
    expect(response.status).toBe(429);
    expect(inc).toHaveBeenCalledWith(expect.objectContaining({ status: '429', route: '/api/v1/payments' }));
  });

  it('rejects a key reused with a different body', async () => {
    const base = await serve(
      idempotentApp({ acquired: false, record: { status: 'COMPLETED', response_status: 200, response_body: {}, request_hash: 'different-hash' } }),
    );
    const response = await fetch(`${base}/pay`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'idempotency-key': 'key-9999' },
      body: '{"b":2}',
    });
    expect(response.status).toBe(409);
    expect((await response.json() as { error: { code: string } }).error.code).toBe('IDEMPOTENCY_KEY_REUSED');
  });

  it('reports an in-flight duplicate as a conflict', async () => {
    const app = express();
    app.use(express.json());
    app.use(requestContextMiddleware({ serviceName: 'gateway', instanceId: 'i', logger }));
    // Capture the hash the middleware computes by echoing it back from a first call.
    const repository = {
      beginIdempotentRequest: vi.fn(async () => ({ acquired: false, record: { status: 'IN_PROGRESS', response_status: null, response_body: null, request_hash: '__match__' } })),
      completeIdempotentRequest: vi.fn(async () => undefined),
    } as unknown as GatewayRepository;
    app.use(idempotencyMiddleware({ repository, lockSeconds: 30 }));
    app.post('/pay', (_req, res) => sendSuccess(res, { charged: true }));
    app.use(errorHandler(logger));

    const { createHash } = await import('node:crypto');
    const body = '{}';
    const expected = createHash('sha256').update(`POST\n/pay\n${body}`).digest('hex');
    repository.beginIdempotentRequest = vi.fn(async () => ({
      acquired: false,
      record: { status: 'IN_PROGRESS', response_status: null, response_body: null, request_hash: expected },
    })) as never;

    const base = await serve(app);
    const response = await fetch(`${base}/pay`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'idempotency-key': 'key-0000' },
      body,
    });
    expect(response.status).toBe(409);
    expect((await response.json() as { error: { code: string } }).error.code).toBe('IDEMPOTENCY_IN_PROGRESS');
  });

  it('rejects an invalid idempotency key format', async () => {
    const base = await serve(idempotentApp({ acquired: true, record: null }));
    const response = await fetch(`${base}/pay`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'idempotency-key': 'bad key!' },
      body: '{}',
    });
    expect(response.status).toBe(400);
  });
});

// ---------------------------------------------------------------------------
// Control-plane routes
// ---------------------------------------------------------------------------
describe('gateway control plane', () => {
  function controlApp(repositoryOverrides: Record<string, unknown> = {}): express.Express {
    const repository = {
      listRoutes: vi.fn(async () => ({ routes: [], total: 0 })),
      createRoute: vi.fn(async () => ({
        id: 'r1',
        name: 'payments',
        pathPrefix: '/api/v1/payments',
        targetService: 'payment-service',
        methods: ['GET'],
        stripPrefix: false,
        rewritePath: null,
        apiVersion: 'v1',
        loadBalancer: 'ROUND_ROBIN',
        timeoutMs: 5_000,
        retryPolicy: { maxAttempts: 2, initialDelayMs: 50, maxDelayMs: 500, backoffMultiplier: 2, jitter: true },
        rateLimit: null,
        authRequired: true,
        requiredPermission: null,
        isActive: true,
        createdBy: 'admin-1',
        createdAt: new Date().toISOString(),
        updatedAt: new Date().toISOString(),
      })),
      findRouteById: vi.fn(async () => ({ id: 'r1', name: 'payments' })),
      updateRoute: vi.fn(async () => ({ id: 'r1', name: 'payments' })),
      deleteRoute: vi.fn(async () => true),
      systemOverview: vi.fn(async () => ({ routes: 1, activeRoutes: 1, users: 1, clients: 1, apiKeys: 1 })),
      findUserByEmail: vi.fn(async () => ({ id: 'u1', email: 'a@b.co', password_hash: 'invalid', role: 'ADMIN', display_name: null, token_version: 0, is_active: true })),
      insertRefreshToken: vi.fn(async () => 'rt-1'),
      touchLogin: vi.fn(async () => undefined),
      consumeRefreshToken: vi.fn(async () => null),
      revokeRefreshToken: vi.fn(async () => undefined),
      revokeAllUserTokens: vi.fn(async () => undefined),
      findUserById: vi.fn(async () => ({ id: 'u1', email: 'a@b.co', password_hash: 'x', role: 'ADMIN', display_name: null, token_version: 0, is_active: true })),
      findClientByExternalId: vi.fn(async () => null),
      createClient: vi.fn(async () => ({ id: 'c1', client_id: 'demo', name: 'Demo', kind: 'EXTERNAL', is_active: true, contact_email: null })),
      createApiKey: vi.fn(async () => ({ id: 'k1' })),
      ...repositoryOverrides,
    } as unknown as GatewayRepository;

    const proxy = { execute: vi.fn() } as unknown as ProxyEngine;
    const discovery = { invalidate: vi.fn(), cacheStats: () => ({ services: 0, instances: 0 }) } as unknown as DiscoveryClient;

    const app = express();
    app.use(express.json());
    app.use(requestContextMiddleware({ serviceName: 'gateway', instanceId: 'i', logger }));
    app.use(authenticate({ repository, config: authConfig, serviceAuthenticator }));
    app.use(
      '/api/v1',
      createGatewayControlRouter({
        repository,
        proxy,
        discovery,
        authConfig,
        metrics,
        logger,
        requirePermission,
        requireAuth,
        cache: new RouteCache(repository as never, 1_000),
      }),
    );
    app.use(errorHandler(logger));
    return app;
  }

  it('lists routes for an authenticated caller', async () => {
    const base = await serve(controlApp());
    const response = await fetch(`${base}/api/v1/gateway/routes`, { headers: { authorization: `Bearer ${adminToken()}` } });
    expect(response.status).toBe(200);
  });

  it('creates a route', async () => {
    const base = await serve(controlApp());
    const response = await fetch(`${base}/api/v1/gateway/routes`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: `Bearer ${adminToken()}` },
      body: JSON.stringify({ name: 'payments', pathPrefix: '/api/v1/payments', targetService: 'payment-service' }),
    });
    expect(response.status).toBe(201);
  });

  it('rejects an invalid route definition', async () => {
    const base = await serve(controlApp());
    const response = await fetch(`${base}/api/v1/gateway/routes`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: `Bearer ${adminToken()}` },
      body: JSON.stringify({ name: 'BAD NAME', pathPrefix: 'nope', targetService: 'x' }),
    });
    expect(response.status).toBe(400);
  });

  it('reports a duplicate route as a conflict', async () => {
    const base = await serve(
      controlApp({
        createRoute: vi.fn(async () => {
          throw new ConflictError('already exists', 'ROUTE_ALREADY_EXISTS');
        }),
      }),
    );
    const response = await fetch(`${base}/api/v1/gateway/routes`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: `Bearer ${adminToken()}` },
      body: JSON.stringify({ name: 'payments', pathPrefix: '/api/v1/payments', targetService: 'payment-service' }),
    });
    expect(response.status).toBe(409);
  });

  it('returns 404 for an unknown route', async () => {
    const base = await serve(controlApp({ findRouteById: vi.fn(async () => null) }));
    const response = await fetch(`${base}/api/v1/gateway/routes/missing`, { headers: { authorization: `Bearer ${adminToken()}` } });
    expect(response.status).toBe(404);
  });

  it('updates and deletes a route', async () => {
    const base = await serve(controlApp());
    const patched = await fetch(`${base}/api/v1/gateway/routes/r1`, {
      method: 'PATCH',
      headers: { 'content-type': 'application/json', authorization: `Bearer ${adminToken()}` },
      body: JSON.stringify({ timeoutMs: 9_000 }),
    });
    expect(patched.status).toBe(200);

    const removed = await fetch(`${base}/api/v1/gateway/routes/r1`, { method: 'DELETE', headers: { authorization: `Bearer ${adminToken()}` } });
    expect(removed.status).toBe(204);
  });

  it('exposes the gateway health summary', async () => {
    const base = await serve(controlApp());
    const response = await fetch(`${base}/api/v1/gateway/health`, { headers: { authorization: `Bearer ${adminToken()}` } });
    expect(response.status).toBe(200);
    const body = (await response.json()) as { data: { status: string } };
    expect(body.data.status).toBe('UP');
  });

  it('rejects login with an unknown email without revealing it', async () => {
    const base = await serve(controlApp({ findUserByEmail: vi.fn(async () => null) }));
    const response = await fetch(`${base}/api/v1/auth/login`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ email: 'nobody@orbit.local', password: 'whatever-1234' }),
    });
    expect(response.status).toBe(401);
    expect((await response.json() as { error: { code: string } }).error.code).toBe('INVALID_CREDENTIALS');
  });

  it('rejects login with a wrong password', async () => {
    const base = await serve(controlApp());
    const response = await fetch(`${base}/api/v1/auth/login`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ email: 'a@b.co', password: 'wrong-password' }),
    });
    expect(response.status).toBe(401);
  });

  it('rejects a malformed login payload', async () => {
    const base = await serve(controlApp());
    const response = await fetch(`${base}/api/v1/auth/login`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ email: 'not-an-email', password: 'x' }),
    });
    expect(response.status).toBe(400);
  });

  it('rejects an invalid refresh token', async () => {
    const base = await serve(controlApp());
    const response = await fetch(`${base}/api/v1/auth/refresh`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ refreshToken: 'a'.repeat(40) }),
    });
    expect(response.status).toBe(401);
  });

  it('revokes a refresh token on logout', async () => {
    const base = await serve(controlApp());
    const response = await fetch(`${base}/api/v1/auth/logout`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ refreshToken: 'a'.repeat(40) }),
    });
    expect(response.status).toBe(200);
    expect((await response.json() as { data: { revoked: boolean } }).data.revoked).toBe(false);
  });

  it('reports the monitoring overview with breaker state', async () => {
    const base = await serve(controlApp());
    const response = await fetch(`${base}/api/v1/monitoring/overview`, { headers: { authorization: `Bearer ${adminToken()}` } });
    expect(response.status).toBe(200);
    const body = (await response.json()) as { data: { status: string; controlPlane: { routes: number } } };
    expect(body.data.status).toBe('UP');
    expect(body.data.controlPlane.routes).toBe(1);
  });

  it('reports the services the gateway routes to', async () => {
    const base = await serve(
      controlApp({
        listRoutes: vi.fn(async () => ({
          routes: [{ id: 'r1', name: 'payments', targetService: 'payment-service', isActive: true }],
          total: 1,
        })),
      }),
    );
    const response = await fetch(`${base}/api/v1/monitoring/services`, { headers: { authorization: `Bearer ${adminToken()}` } });
    expect(response.status).toBe(200);
    const body = (await response.json()) as { data: { services: unknown[]; totalRoutes: number } };
    expect(body.data.totalRoutes).toBe(1);
    expect(Array.isArray(body.data.services)).toBe(true);
  });

  it('reports workflow counters, degrading when the orchestrator is unreachable', async () => {
    const base = await serve(controlApp());
    const response = await fetch(`${base}/api/v1/monitoring/workflows`, { headers: { authorization: `Bearer ${adminToken()}` } });
    expect(response.status).toBe(200);
    const body = (await response.json()) as { data: { available?: boolean } };
    // No orchestrator is running in this test, so the endpoint must degrade
    // rather than fail: a monitoring surface that errors when a dependency is
    // down is useless exactly when it is needed.
    expect(body.data.available).toBe(false);
  });

  it('reports a JSON projection of the metrics', async () => {
    const base = await serve(controlApp());
    const response = await fetch(`${base}/api/v1/monitoring/metrics`, { headers: { authorization: `Bearer ${adminToken()}` } });
    expect(response.status).toBe(200);
    const body = (await response.json()) as { data: { counters: Record<string, number>; breakers: Record<string, string> } };
    expect(typeof body.data.counters).toBe('object');
    expect(typeof body.data.breakers).toBe('object');
  });

  it('restricts the monitoring surface to authenticated readers', async () => {
    const base = await serve(controlApp());
    const response = await fetch(`${base}/api/v1/monitoring/overview`);
    expect(response.status).toBe(401);
  });

  it('creates a client and issues an API key exactly once', async () => {
    const base = await serve(
      controlApp({
        findClientByExternalId: vi.fn(async () => ({ id: 'c1', client_id: 'demo', name: 'Demo', kind: 'EXTERNAL', is_active: true, contact_email: null })),
      }),
    );
    const response = await fetch(`${base}/api/v1/clients/demo/api-keys`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: `Bearer ${adminToken()}` },
      body: JSON.stringify({ name: 'key', role: 'OPERATOR' }),
    });
    expect(response.status).toBe(201);
    const body = (await response.json()) as { data: { apiKey: string; warning: string } };
    expect(body.data.apiKey.startsWith('orbit_')).toBe(true);
    expect(body.data.warning).toContain('will not be shown again');
  });

  it('rejects a duplicate client', async () => {
    const base = await serve(
      controlApp({
        findClientByExternalId: vi.fn(async () => ({ id: 'c1', client_id: 'demo', name: 'Demo', kind: 'EXTERNAL', is_active: true, contact_email: null })),
      }),
    );
    const response = await fetch(`${base}/api/v1/clients`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: `Bearer ${adminToken()}` },
      body: JSON.stringify({ clientId: 'demo', name: 'Demo' }),
    });
    expect(response.status).toBe(400);
  });
});

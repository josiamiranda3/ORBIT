import { afterEach, describe, expect, it, vi } from 'vitest';
import http from 'node:http';
import type { AddressInfo } from 'node:net';
import express from 'express';
import {
  Metrics,
  createLogger,
  errorHandler,
  requestContextMiddleware,
  UpstreamError,
} from '@orbit/core';
import { createDataPlaneRouter, RouteCache } from '../src/routes.js';
import { requireAuth } from '../src/auth.js';
import type { ProxyEngine, ProxyResponse } from '../src/proxy.js';
import type { GatewayRepository } from '../src/repository.js';
import type { RouteRecord } from '../src/domain.js';

const logger = createLogger({ serviceName: 'data-plane-test', instanceId: 'i', level: 'silent' });
const metrics = new Metrics({ serviceName: 'data-plane-test', instanceId: 'i', defaultMetrics: false });
void metrics;

interface Handle {
  close: () => Promise<void>;
}

const servers: Handle[] = [];

async function serve(app: express.Express): Promise<string> {
  const server = http.createServer(app);
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const address = server.address() as AddressInfo;
  servers.push({ close: () => new Promise<void>((resolve) => server.close(() => resolve())) });
  return `http://127.0.0.1:${address.port}`;
}

afterEach(async () => {
  await Promise.all(servers.splice(0).map((server) => server.close()));
});

function route(overrides: Partial<RouteRecord> = {}): RouteRecord {
  return {
    id: 'r1',
    name: 'payments',
    pathPrefix: '/api/v1/payments',
    targetService: 'payment-service',
    methods: ['GET', 'POST'],
    stripPrefix: true,
    rewritePath: '/payments',
    apiVersion: 'v1',
    loadBalancer: 'ROUND_ROBIN',
    timeoutMs: 1_000,
    retryPolicy: { maxAttempts: 1, initialDelayMs: 10, maxDelayMs: 10, backoffMultiplier: 2, jitter: false },
    rateLimit: null,
    authRequired: false,
    requiredPermission: null,
    isActive: true,
    createdBy: null,
    createdAt: new Date().toISOString(),
    updatedAt: new Date().toISOString(),
    ...overrides,
  };
}

function buildApp(options: { routes: RouteRecord[]; execute?: ProxyEngine['execute'] }): express.Express {
  const repository = {
    listRoutes: vi.fn(async () => ({ routes: options.routes, total: options.routes.length })),
  } as unknown as GatewayRepository;

  const execute =
    options.execute ??
    (async (): Promise<ProxyResponse> => ({
      status: 200,
      headers: { 'content-type': 'application/json' },
      body: Buffer.from(JSON.stringify({ data: { routed: true } })),
      upstream: { service: 'payment-service', instanceId: 'p1' },
      attempts: 1,
      durationMs: 4,
    }));

  const proxy = { execute: vi.fn(execute) } as unknown as ProxyEngine;
  const routeCache = new RouteCache(repository, 60_000);

  const app = express();
  app.use(express.json());
  app.use(requestContextMiddleware({ serviceName: 'gateway', instanceId: 'i', logger }));
  app.use('/api/v1', createDataPlaneRouter({ repository, proxy, routeCache, requireAuth }));
  app.use(errorHandler(logger));
  (app as express.Express & { proxy: ProxyEngine }).proxy = proxy;
  return app;
}

describe('gateway data plane', () => {
  it('proxies a matched request and exposes gateway headers', async () => {
    const app = buildApp({ routes: [route()] });
    const base = await serve(app);
    const response = await fetch(`${base}/api/v1/payments?limit=2`);
    expect(response.status).toBe(200);
    expect(response.headers.get('x-orbit-route')).toBe('payments');
    expect(response.headers.get('x-orbit-upstream')).toBe('payment-service/p1');
    expect(response.headers.get('x-orbit-attempts')).toBe('1');
    expect(response.headers.get('x-orbit-api-version')).toBe('v1');
    expect(await response.json()).toEqual({ data: { routed: true } });
  });

  it('forwards the FULL path so the route prefix matches', async () => {
    const app = buildApp({ routes: [route()] });
    const base = await serve(app);
    await fetch(`${base}/api/v1/payments/abc?x=1`);
    const proxy = (app as express.Express & { proxy: ProxyEngine }).proxy;
    expect(proxy.execute).toHaveBeenCalledWith(
      expect.objectContaining({ pathPrefix: '/api/v1/payments' }),
      expect.objectContaining({ path: '/api/v1/payments/abc', search: '?x=1' }),
      expect.anything(),
    );
  });

  it('answers 404 when no route matches', async () => {
    const app = buildApp({ routes: [route()] });
    const base = await serve(app);
    const response = await fetch(`${base}/api/v1/unknown`);
    expect(response.status).toBe(404);
  });

  it('does not match a different HTTP method', async () => {
    const app = buildApp({ routes: [route({ methods: ['GET'] })] });
    const base = await serve(app);
    const response = await fetch(`${base}/api/v1/payments`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: '{}' });
    expect(response.status).toBe(404);
  });

  it('requires authentication when the route demands it', async () => {
    const app = buildApp({ routes: [route({ authRequired: true })] });
    const base = await serve(app);
    const response = await fetch(`${base}/api/v1/payments`);
    expect(response.status).toBe(401);
  });

  it('propagates an upstream failure as a gateway error', async () => {
    const app = buildApp({
      routes: [route()],
      execute: async () => {
        throw new UpstreamError('no healthy instance');
      },
    });
    const base = await serve(app);
    const response = await fetch(`${base}/api/v1/payments`);
    expect(response.status).toBe(502);
    expect((await response.json() as { error: { code: string } }).error.code).toBe('UPSTREAM_UNAVAILABLE');
  });

  it('passes a non-2xx upstream response through unchanged', async () => {
    const app = buildApp({
      routes: [route()],
      execute: async () => ({
        status: 422,
        headers: { 'content-type': 'application/json' },
        body: Buffer.from(JSON.stringify({ error: { code: 'INVALID' } })),
        upstream: { service: 'payment-service', instanceId: 'p1' },
        attempts: 1,
        durationMs: 2,
      }),
    });
    const base = await serve(app);
    const response = await fetch(`${base}/api/v1/payments`);
    expect(response.status).toBe(422);
    expect(await response.json()).toEqual({ error: { code: 'INVALID' } });
  });

  it('marks the request idempotent when the header is present', async () => {
    const app = buildApp({ routes: [route()] });
    const base = await serve(app);
    await fetch(`${base}/api/v1/payments`, { method: 'POST', headers: { 'content-type': 'application/json', 'idempotency-key': 'abc-123' }, body: '{"a":1}' });
    const proxy = (app as express.Express & { proxy: ProxyEngine }).proxy;
    expect(proxy.execute).toHaveBeenCalledWith(expect.anything(), expect.anything(), { idempotent: true });
  });

  it('does not forward an empty body', async () => {
    const app = buildApp({ routes: [route()] });
    const base = await serve(app);
    await fetch(`${base}/api/v1/payments`, { method: 'POST', headers: { 'content-type': 'application/json' } });
    const proxy = (app as express.Express & { proxy: ProxyEngine }).proxy;
    const args = (proxy.execute as unknown as { mock: { calls: unknown[][] } }).mock.calls[0];
    expect((args?.[1] as { body: unknown }).body).toBeUndefined();
  });
});

import { describe, expect, it, vi } from 'vitest';
import {
  CircuitBreakerRegistry,
  LoadBalancer,
  Metrics,
  UpstreamError,
  TimeoutError,
  CircuitOpenError,
  createLogger,
  buildContext,
  runWithContext,
  verifyAccessToken,
  issueAccessToken,
  hashPassword,
  verifyPassword,
  parseApiKey,
  verifyApiKey,
  hashApiKey,
} from '@orbit/core';
import { ProxyEngine } from '../src/proxy.js';
import { DiscoveryClient } from '../src/discovery-client.js';
import { type AuthConfig, createApiKeyMaterial, mintDownstreamToken } from '../src/auth.js';
import { createRateLimiter, applyRateLimitHeaders } from '../src/rate-limit.js';
import { RouteCache } from '../src/routes.js';
import { matchRoute, resolveUpstreamPath, type RouteRecord, type UpstreamInstance } from '../src/domain.js';
import type { GatewayRepository } from '../src/repository.js';

const logger = createLogger({ serviceName: 'gw-test', instanceId: 'i', level: 'silent' });
const metrics = new Metrics({ serviceName: 'gw-test', instanceId: 'i', defaultMetrics: false });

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
    retryPolicy: { maxAttempts: 2, initialDelayMs: 10, maxDelayMs: 50, backoffMultiplier: 2, jitter: false },
    rateLimit: null,
    authRequired: true,
    requiredPermission: null,
    isActive: true,
    createdBy: null,
    createdAt: new Date().toISOString(),
    updatedAt: new Date().toISOString(),
    ...overrides,
  };
}

function discovery(instances: UpstreamInstance[]): DiscoveryClient {
  return {
    resolve: vi.fn(async () => instances),
    evictInstance: vi.fn(),
    invalidate: vi.fn(),
    cacheStats: () => ({ services: 1, instances: instances.length }),
  } as unknown as DiscoveryClient;
}

function engineWith(instances: UpstreamInstance[], overrides: Partial<RouteRecord> = {}) {
  const engine = new ProxyEngine({
    discovery: discovery(instances),
    loadBalancer: new LoadBalancer(),
    breakers: new CircuitBreakerRegistry({ failureThreshold: 100, recoveryTimeoutMs: 1_000 }),
    metrics,
    logger,
    hopByHopHeaders: ['connection', 'host', 'content-length'],
    blockedRequestHeaders: ['authorization', 'x-api-key'],
  });
  return { engine, route: route(overrides) };
}

function mockFetch(handler: (url: string, init: RequestInit) => Promise<Response>): void {
  vi.stubGlobal('fetch', handler);
}

const instance: UpstreamInstance = {
  id: 'inst-1',
  serviceName: 'payment-service',
  instanceId: 'p1',
  baseUrl: 'http://payment:8091',
  weight: 1,
  healthStatus: 'HEALTHY',
  version: '1.0.0',
};

describe('ProxyEngine', () => {
  it('forwards a request and returns the upstream response', async () => {
    mockFetch(async () => new Response(JSON.stringify({ data: { ok: true } }), { status: 200, headers: { 'content-type': 'application/json' } }));
    const { engine } = engineWith([instance]);

    const result = await engine.execute(route(), {
      method: 'GET',
      path: '/api/v1/payments',
      search: '?limit=1',
      headers: { host: 'localhost', authorization: 'Bearer secret', accept: 'application/json' },
      body: undefined,
      clientIp: '127.0.0.1',
    });

    expect(result.status).toBe(200);
    expect(result.upstream.instanceId).toBe('p1');
    expect(result.attempts).toBe(1);
  });

  it('strips hop-by-hop and credential headers before forwarding', async () => {
    let captured: Record<string, string> = {};
    mockFetch(async (_url, init) => {
      captured = init.headers as Record<string, string>;
      return new Response('{}', { status: 200 });
    });
    const { engine } = engineWith([instance]);

    await engine.execute(route(), {
      method: 'GET',
      path: '/api/v1/payments',
      search: '',
      headers: { host: 'localhost', authorization: 'Bearer secret', 'x-api-key': 'key', connection: 'keep-alive', accept: 'application/json' },
      body: undefined,
      clientIp: '10.0.0.1',
    });

    expect(captured['authorization']).toBeUndefined();
    expect(captured['x-api-key']).toBeUndefined();
    expect(captured['connection']).toBeUndefined();
    expect(captured['host']).toBeUndefined();
    expect(captured['x-forwarded-for']).toBe('10.0.0.1');
    expect(captured['x-gateway-route']).toBe('payments');
  });

  it('propagates request, correlation and trace identifiers', async () => {
    let captured: Record<string, string> = {};
    mockFetch(async (_url, init) => {
      captured = init.headers as Record<string, string>;
      return new Response('{}', { status: 200 });
    });
    const { engine } = engineWith([instance]);
    const context = buildContext({ requestId: 'r-1', correlationId: 'c-1', traceId: '4bf92f3577b34da6a3ce929d0e0e4736', spanId: '00f067aa0ba902b7', serviceName: 'gw', instanceId: 'i' });

    await runWithContext(context, async () => {
      await engine.execute(route(), { method: 'GET', path: '/api/v1/payments', search: '', headers: {}, body: undefined, clientIp: '1.1.1.1' });
    });

    expect(captured['x-request-id']).toBe('r-1');
    expect(captured['x-correlation-id']).toBe('c-1');
    expect(captured['traceparent']).toContain('4bf92f3577b34da6a3ce929d0e0e4736');
  });

  it('fails fast when no instance is available', async () => {
    const { engine } = engineWith([]);
    await expect(engine.execute(route(), { method: 'GET', path: '/api/v1/payments', search: '', headers: {}, body: undefined, clientIp: '1.1.1.1' })).rejects.toThrow(/No healthy instances/);
  });

  it('retries an idempotent request on a second instance', async () => {
    let attempts = 0;
    mockFetch(async () => {
      attempts += 1;
      if (attempts === 1) throw new UpstreamError('boom', { retryable: true });
      return new Response('{}', { status: 200 });
    });
    const second: UpstreamInstance = { ...instance, id: 'inst-2', instanceId: 'p2', baseUrl: 'http://payment2:8091' };
    const { engine } = engineWith([instance, second]);

    const result = await engine.execute(route(), { method: 'GET', path: '/api/v1/payments', search: '', headers: {}, body: undefined, clientIp: '1.1.1.1' });
    expect(result.status).toBe(200);
    expect(result.attempts).toBe(2);
  });

  it('does not retry a POST without an idempotency key', async () => {
    let attempts = 0;
    mockFetch(async () => {
      attempts += 1;
      throw new UpstreamError('boom', { retryable: true });
    });
    const { engine } = engineWith([instance]);

    await expect(
      engine.execute(route(), { method: 'POST', path: '/api/v1/payments', search: '', headers: {}, body: Buffer.from('{}'), clientIp: '1.1.1.1' }),
    ).rejects.toThrow();
    expect(attempts).toBe(1);
  });

  it('retries a POST when the caller supplied an idempotency key', async () => {
    let attempts = 0;
    mockFetch(async () => {
      attempts += 1;
      if (attempts === 1) throw new UpstreamError('boom', { retryable: true });
      return new Response('{}', { status: 201 });
    });
    const { engine } = engineWith([instance]);

    const result = await engine.execute(
      route(),
      { method: 'POST', path: '/api/v1/payments', search: '', headers: {}, body: Buffer.from('{}'), clientIp: '1.1.1.1' },
      { idempotent: true },
    );
    expect(result.status).toBe(201);
    expect(attempts).toBe(2);
  });

  it('surfaces a timeout when the upstream exceeds the route budget', async () => {
    mockFetch(async (_url, init) => {
      await new Promise((resolve, reject) => {
        const timer = setTimeout(resolve, 5_000);
        init.signal?.addEventListener('abort', () => {
          clearTimeout(timer);
          reject(Object.assign(new Error('aborted'), { name: 'AbortError' }));
        });
      });
      return new Response('{}', { status: 200 });
    });
    const { engine } = engineWith([instance], { timeoutMs: 50 });

    await expect(engine.execute(route({ timeoutMs: 50 }), { method: 'GET', path: '/api/v1/payments', search: '', headers: {}, body: undefined, clientIp: '1.1.1.1' })).rejects.toBeInstanceOf(TimeoutError);
  });

  it('does not retry into an open circuit', async () => {
    mockFetch(async () => {
      throw new UpstreamError('down', { retryable: true });
    });
    const breakers = new CircuitBreakerRegistry({ failureThreshold: 1, recoveryTimeoutMs: 60_000 });
    const engine = new ProxyEngine({
      discovery: discovery([instance]),
      loadBalancer: new LoadBalancer(),
      breakers,
      metrics,
      logger,
      hopByHopHeaders: [],
      blockedRequestHeaders: [],
    });

    await expect(engine.execute(route(), { method: 'GET', path: '/api/v1/payments', search: '', headers: {}, body: undefined, clientIp: '1.1.1.1' })).rejects.toThrow();
    await expect(engine.execute(route(), { method: 'GET', path: '/api/v1/payments', search: '', headers: {}, body: undefined, clientIp: '1.1.1.1' })).rejects.toBeInstanceOf(CircuitOpenError);
  });

  it('tracks in-flight requests per instance for least-connections', async () => {
    let release: () => void = () => undefined;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    mockFetch(async () => {
      await gate;
      return new Response('{}', { status: 200 });
    });
    const { engine } = engineWith([instance]);

    const pending = engine.execute(route(), { method: 'GET', path: '/api/v1/payments', search: '', headers: {}, body: undefined, clientIp: '1.1.1.1' });
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(engine.inFlightCount('inst-1')).toBe(1);
    release();
    await pending;
    expect(engine.inFlightCount('inst-1')).toBe(0);
  });

  it('preserves the query string and rewrites the path', async () => {
    let capturedUrl = '';
    mockFetch(async (url) => {
      capturedUrl = String(url);
      return new Response('{}', { status: 200 });
    });
    const { engine } = engineWith([instance]);

    await engine.execute(route(), { method: 'GET', path: '/api/v1/payments/abc', search: '?a=1&b=2', headers: {}, body: undefined, clientIp: '1.1.1.1' });
    expect(capturedUrl).toBe('http://payment:8091/payments/abc?a=1&b=2');
  });
});

describe('DiscoveryClient', () => {
  it('caches discovery results and serves them within the TTL', async () => {
    let calls = 0;
    mockFetch(async () => {
      calls += 1;
      return new Response(
        JSON.stringify({
          data: {
            instances: [
              { id: 'i1', serviceName: 'svc', instanceId: 'a', protocol: 'http', host: 'h', port: 80, basePath: '', weight: 1, healthStatus: 'HEALTHY', version: '1' },
            ],
          },
        }),
        { status: 200 },
      );
    });
    const client = new DiscoveryClient({
      registryUrl: 'http://registry',
      cacheTtlMs: 10_000,
      staleTtlMs: 60_000,
      requestTimeoutMs: 1_000,
      serviceAuthHeader: () => 'svc:1:n:s',
      logger,
      breakers: new CircuitBreakerRegistry({ failureThreshold: 10 }),
    });

    const first = await client.resolve('svc');
    const second = await client.resolve('svc');
    expect(first).toHaveLength(1);
    expect(second).toHaveLength(1);
    expect(calls).toBe(1);
    expect(client.cacheStats().instances).toBe(1);
  });

  it('serves stale data when the registry is unreachable', async () => {
    let fail = false;
    mockFetch(async () => {
      if (fail) throw new UpstreamError('registry down', { retryable: true });
      return new Response(
        JSON.stringify({ data: { instances: [{ id: 'i1', serviceName: 'svc', instanceId: 'a', protocol: 'http', host: 'h', port: 80, basePath: '', weight: 1, healthStatus: 'HEALTHY', version: '1' }] } }),
        { status: 200 },
      );
    });
    const client = new DiscoveryClient({
      registryUrl: 'http://registry',
      cacheTtlMs: 0,
      staleTtlMs: 60_000,
      requestTimeoutMs: 1_000,
      serviceAuthHeader: () => 'svc:1:n:s',
      logger,
      breakers: new CircuitBreakerRegistry({ failureThreshold: 100 }),
    });

    expect(await client.resolve('svc')).toHaveLength(1);
    fail = true;
    // Cache TTL is 0, so the next call re-fetches, fails, and falls back.
    expect(await client.resolve('svc')).toHaveLength(1);
  });

  it('throws a not-registered error on 404', async () => {
    mockFetch(async () => new Response('{}', { status: 404 }));
    const client = new DiscoveryClient({
      registryUrl: 'http://registry',
      cacheTtlMs: 1_000,
      staleTtlMs: 1_000,
      requestTimeoutMs: 1_000,
      serviceAuthHeader: () => 'svc:1:n:s',
      logger,
      breakers: new CircuitBreakerRegistry({ failureThreshold: 100 }),
    });
    await expect(client.resolve('missing')).rejects.toThrow(/not registered/);
  });

  it('evicts a failed instance from the cache', async () => {
    mockFetch(async () =>
      new Response(
        JSON.stringify({
          data: {
            instances: [
              { id: 'i1', serviceName: 'svc', instanceId: 'a', protocol: 'http', host: 'h', port: 80, basePath: '', weight: 1, healthStatus: 'HEALTHY', version: '1' },
              { id: 'i2', serviceName: 'svc', instanceId: 'b', protocol: 'http', host: 'h2', port: 80, basePath: '', weight: 1, healthStatus: 'HEALTHY', version: '1' },
            ],
          },
        }),
        { status: 200 },
      ),
    );
    const client = new DiscoveryClient({
      registryUrl: 'http://registry',
      cacheTtlMs: 10_000,
      staleTtlMs: 60_000,
      requestTimeoutMs: 1_000,
      serviceAuthHeader: () => 'svc:1:n:s',
      logger,
      breakers: new CircuitBreakerRegistry({ failureThreshold: 100 }),
    });

    await client.resolve('svc');
    client.evictInstance('svc', 'i1');
    expect(await client.resolve('svc')).toHaveLength(1);
  });
});

describe('gateway auth helpers', () => {
  const config: AuthConfig = {
    jwt: { secret: 'j'.repeat(40), issuer: 'orbit', audience: 'orbit-api', accessTtlSeconds: 900, refreshTtlSeconds: 86_400 },
    serviceAuthSecret: 's'.repeat(40),
    allowAnonymousReads: false,
  };

  it('mints a short-lived downstream token scoped to the target service', () => {
    const token = mintDownstreamToken(config, { id: 'user-1', type: 'user', role: 'OPERATOR', scopes: [] }, 'payment-service');
    const claims = verifyAccessToken({ ...config.jwt, audience: 'orbit-service:payment-service' }, token);
    expect(claims.sub).toBe('user-1');
    expect(claims.typ).toBe('service');
    expect(claims.exp - claims.iat).toBeLessThanOrEqual(60);
  });

  it('generates API key material that verifies', () => {
    const material = createApiKeyMaterial();
    expect(material.apiKey.startsWith('orbit_')).toBe(true);
    expect(material.hash).toBe(hashApiKey(parseApiKey(material.apiKey)!.secret));
    expect(verifyApiKey(material.apiKey, material.hash)).toBe(true);
    expect(material.prefix).toHaveLength(8);
  });

  it('hashes and verifies an admin password', async () => {
    const hash = await hashPassword('Adm1n-Password!');
    expect(await verifyPassword('Adm1n-Password!', hash)).toBe(true);
  });

  it('issues a token that survives a round trip', () => {
    const issued = issueAccessToken(config.jwt, { subject: 'u', role: 'VIEWER', type: 'user' });
    expect(verifyAccessToken(config.jwt, issued.token).sub).toBe('u');
  });
});

describe('rate limiter middleware', () => {
  it('sets X-RateLimit headers from a decision', () => {
    const headers: Record<string, string> = {};
    applyRateLimitHeaders({ setHeader: (key: string, value: string) => { headers[key] = value; } } as never, {
      allowed: true,
      limit: 100,
      remaining: 42,
      retryAfterMs: 0,
      resetAtMs: Date.now() + 1_000,
    });
    expect(headers['x-ratelimit-limit']).toBe('100');
    expect(headers['x-ratelimit-remaining']).toBe('42');
  });

  it('rejects a request when the global bucket is exhausted', async () => {
    const middleware = createRateLimiter({
      redisLimiter: { consume: async () => ({ allowed: false, limit: 10, remaining: 0, retryAfterMs: 500, resetAtMs: Date.now() }) } as never,
      config: { globalRps: 10, globalBurst: 10, clientRps: 10, clientBurst: 10 },
      logger,
      metrics,
      isRedisHealthy: () => true,
    });

    const next = vi.fn();
    await middleware({ method: 'GET', headers: {}, ip: '1.1.1.1' } as never, { setHeader: vi.fn() } as never, next as never);
    expect(next).toHaveBeenCalledWith(expect.objectContaining({ status: 429 }));
  });
});

describe('RouteCache', () => {
  it('caches routes for the configured TTL and can be invalidated', async () => {
    let calls = 0;
    const repository = {
      listRoutes: async () => {
        calls += 1;
        return { routes: [route()], total: 1 };
      },
    } as unknown as GatewayRepository;

    const cache = new RouteCache(repository, 5_000);
    await cache.get();
    await cache.get();
    expect(calls).toBe(1);

    cache.invalidate();
    await cache.get();
    expect(calls).toBe(2);
  });
});

describe('routing helpers used by the data plane', () => {
  it('resolves the upstream path for strip + rewrite modes', () => {
    expect(resolveUpstreamPath(route(), '/api/v1/payments/9', '')).toBe('/payments/9');
    expect(resolveUpstreamPath(route({ rewritePath: null }), '/api/v1/payments/9', '')).toBe('/9');
    expect(resolveUpstreamPath(route({ stripPrefix: false, rewritePath: null }), '/api/v1/payments/9', '')).toBe('/api/v1/payments/9');
  });

  it('selects the most specific route', () => {
    const routes = [route({ name: 'broad', pathPrefix: '/api' }), route({ name: 'narrow', pathPrefix: '/api/v1/payments' })];
    expect(matchRoute(routes, 'GET', '/api/v1/payments')?.name).toBe('narrow');
  });
});

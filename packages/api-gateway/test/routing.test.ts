import { describe, expect, it } from 'vitest';
import { resolveUpstreamPath, matchRoute, createRouteSchema, type RouteRecord } from '../src/domain.js';
import { buildTraceparent } from '../src/proxy.js';

function route(overrides: Partial<RouteRecord> = {}): RouteRecord {
  return {
    id: 'route-1',
    name: 'payments',
    pathPrefix: '/api/v1/payments',
    targetService: 'payment-service',
    methods: ['GET', 'POST'],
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
    createdBy: null,
    createdAt: new Date().toISOString(),
    updatedAt: new Date().toISOString(),
    ...overrides,
  };
}

describe('gateway routing', () => {
  it('preserves the path when no rewrite is configured', () => {
    expect(resolveUpstreamPath(route(), '/api/v1/payments/123', '?x=1')).toBe('/api/v1/payments/123?x=1');
  });

  it('strips the prefix when requested', () => {
    const strip = route({ stripPrefix: true });
    expect(resolveUpstreamPath(strip, '/api/v1/payments/123', '')).toBe('/123');
  });

  it('rewrites to an explicit target path', () => {
    const rewrite = route({ rewritePath: '/payments', stripPrefix: true });
    expect(resolveUpstreamPath(rewrite, '/api/v1/payments/123', '?a=b')).toBe('/payments/123?a=b');
    expect(resolveUpstreamPath(rewrite, '/api/v1/payments', '')).toBe('/payments');
  });

  it('preserves query parameters verbatim', () => {
    const rewrite = route({ rewritePath: '/payments', stripPrefix: true });
    expect(resolveUpstreamPath(rewrite, '/api/v1/payments', '?limit=10&offset=20')).toBe('/payments?limit=10&offset=20');
  });

  it('matches the exact prefix and nested paths', () => {
    const routes = [route()];
    expect(matchRoute(routes, 'GET', '/api/v1/payments')?.name).toBe('payments');
    expect(matchRoute(routes, 'GET', '/api/v1/payments/abc')?.name).toBe('payments');
    expect(matchRoute(routes, 'GET', '/api/v1/paymentsX')).toBeUndefined();
  });

  it('prefers the most specific prefix', () => {
    const routes = [route({ name: 'broad', pathPrefix: '/api/v1' }), route({ name: 'specific', pathPrefix: '/api/v1/payments' })];
    expect(matchRoute(routes, 'GET', '/api/v1/payments/1')?.name).toBe('specific');
  });

  it('ignores inactive routes and wrong methods', () => {
    const routes = [route({ isActive: false })];
    expect(matchRoute(routes, 'GET', '/api/v1/payments')).toBeUndefined();
    const getOnly = [route({ methods: ['GET'] })];
    expect(matchRoute(getOnly, 'POST', '/api/v1/payments')).toBeUndefined();
  });

  it('validates route definitions', () => {
    const valid = createRouteSchema.safeParse({ name: 'orders', pathPrefix: '/api/v1/orders', targetService: 'order-service' });
    expect(valid.success).toBe(true);

    const invalidPrefix = createRouteSchema.safeParse({ name: 'orders', pathPrefix: 'api/v1/orders', targetService: 'order-service' });
    expect(invalidPrefix.success).toBe(false);

    const invalidService = createRouteSchema.safeParse({ name: 'orders', pathPrefix: '/api/v1/orders', targetService: 'Order_Service' });
    expect(invalidService.success).toBe(false);

    const invalidTimeout = createRouteSchema.safeParse({ name: 'orders', pathPrefix: '/api/v1/orders', targetService: 'order-service', timeoutMs: 10 });
    expect(invalidTimeout.success).toBe(false);
  });

  it('matches using the full path when mounted under /api/v1', () => {
    // Regression: the data plane is mounted with app.use('/api/v1', router), so
    // req.path is '/payments'. Matching on the relative path would never find a
    // route whose prefix is '/api/v1/payments'.
    const routes = [route()];
    const fullPath = '/api/v1' + '/payments';
    expect(matchRoute(routes, 'GET', fullPath)?.name).toBe('payments');
    expect(matchRoute(routes, 'GET', '/payments')).toBeUndefined();
  });

  it('rebuilds a valid W3C traceparent', () => {
    const traceId = '4bf92f3577b34da6a3ce929d0e0e4736';
    expect(buildTraceparent(traceId, '00f067aa0ba902b7')).toBe(`00-${traceId}-00f067aa0ba902b7-01`);
    expect(buildTraceparent(traceId)).toBe(`00-${traceId}-0000000000000000-01`);
  });
});

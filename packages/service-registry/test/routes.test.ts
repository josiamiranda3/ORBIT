import { afterEach, describe, expect, it, vi } from 'vitest';
import http from 'node:http';
import type { AddressInfo } from 'node:net';
import express from 'express';
import { AuthenticationError, createLogger, errorHandler, requestContextMiddleware } from '@orbit/core';
import { createRegistryRouter } from '../src/routes.js';
import type { RegistryService } from '../src/service.js';
import type { HealthProber } from '../src/health-prober.js';
import type { ServiceInstanceRecord, ServiceRecord } from '../src/domain.js';

const logger = createLogger({ serviceName: 'registry-routes-test', instanceId: 'i', level: 'silent' });

const instance: ServiceInstanceRecord = {
  id: 'i1',
  serviceName: 'payment-service',
  instanceId: 'p1',
  host: 'localhost',
  port: 8091,
  protocol: 'http',
  basePath: '',
  version: '1.0.0',
  weight: 1,
  healthStatus: 'HEALTHY',
  healthCheckedAt: null,
  consecutiveFailures: 0,
  consecutiveSuccesses: 2,
  lastLatencyMs: 4,
  metadata: {},
  registeredAt: new Date().toISOString(),
  lastHeartbeatAt: new Date().toISOString(),
  expiresAt: new Date(Date.now() + 60_000).toISOString(),
  status: 'ACTIVE',
  healthCheckPath: '/health',
};

const service: ServiceRecord = {
  id: 's1',
  name: 'payment-service',
  displayName: null,
  description: null,
  owner: null,
  createdAt: new Date().toISOString(),
  updatedAt: new Date().toISOString(),
  instanceCount: 1,
  healthyCount: 1,
  instances: [instance],
};

interface Server {
  close: () => Promise<void>;
}

const servers: Server[] = [];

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

function buildApp(options: { denyWrites?: boolean; serviceOverrides?: Record<string, unknown> } = {}): express.Express {
  const registry = {
    register: vi.fn(async () => ({ instance, created: true })),
    heartbeat: vi.fn(async () => instance),
    deregister: vi.fn(async () => undefined),
    list: vi.fn(async () => ({ services: [service], total: 1 })),
    get: vi.fn(async () => service),
    discover: vi.fn(async () => ({ service: 'payment-service', strategy: 'ROUND_ROBIN', instances: [instance], selected: instance })),
    healthSummary: vi.fn(async () => ({ totalServices: 1, totalInstances: 1, byStatus: { HEALTHY: 1 } })),
    ...options.serviceOverrides,
  } as unknown as RegistryService;

  const prober = { sweep: vi.fn(async () => ({ probed: 1, healthy: 1, degraded: 0, unhealthy: 0, skipped: 0 })) } as unknown as HealthProber;

  const app = express();
  app.use(express.json());
  app.use(requestContextMiddleware({ serviceName: 'registry', instanceId: 'i', logger }));
  app.use(
    '/api/v1',
    createRegistryRouter({
      service: registry,
      prober,
      requireWriteAccess: () => {
        if (options.denyWrites) throw new AuthenticationError('write denied', 'SERVICE_AUTH_REQUIRED');
      },
    }),
  );
  app.use(errorHandler(logger));
  (app as express.Express & { registry: RegistryService; prober: HealthProber }).registry = registry;
  (app as express.Express & { registry: RegistryService; prober: HealthProber }).prober = prober;
  return app;
}

const registration = {
  serviceName: 'payment-service',
  instanceId: 'p1',
  host: 'localhost',
  port: 8091,
};

describe('registry HTTP routes', () => {
  it('registers an instance', async () => {
    const base = await serve(buildApp());
    const response = await fetch(`${base}/api/v1/registry/services`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify(registration),
    });
    expect(response.status).toBe(201);
    expect(response.headers.get('location')).toContain('/api/v1/registry/services/payment-service');
  });

  it('rejects an invalid registration payload', async () => {
    const base = await serve(buildApp());
    const response = await fetch(`${base}/api/v1/registry/services`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ serviceName: 'UPPER', instanceId: 'p1', host: 'localhost', port: 8091 }),
    });
    expect(response.status).toBe(400);
    expect((await response.json() as { error: { code: string } }).error.code).toBe('VALIDATION_ERROR');
  });

  it('denies a write without a verified identity', async () => {
    const base = await serve(buildApp({ denyWrites: true }));
    const response = await fetch(`${base}/api/v1/registry/services`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify(registration),
    });
    expect(response.status).toBe(401);
  });

  it('lists services with pagination metadata', async () => {
    const base = await serve(buildApp());
    const response = await fetch(`${base}/api/v1/registry/services?page=1&pageSize=10`);
    expect(response.status).toBe(200);
    const body = (await response.json()) as { data: unknown[]; meta: { pagination: { total: number } } };
    expect(body.data).toHaveLength(1);
    expect(body.meta.pagination.total).toBe(1);
  });

  it('rejects an invalid includeInstances value', async () => {
    const base = await serve(buildApp());
    const response = await fetch(`${base}/api/v1/registry/services?includeInstances=maybe`);
    expect(response.status).toBe(400);
  });

  it('returns one service by name', async () => {
    const base = await serve(buildApp());
    const response = await fetch(`${base}/api/v1/registry/services/payment-service`);
    expect(response.status).toBe(200);
    expect((await response.json() as { data: { name: string } }).data.name).toBe('payment-service');
  });

  it('sends a heartbeat for a known instance', async () => {
    const base = await serve(buildApp());
    const response = await fetch(`${base}/api/v1/registry/services/payment-service/heartbeat?instanceId=p1`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ status: 'HEALTHY' }),
    });
    expect(response.status).toBe(200);
  });

  it('requires an instance identity for a heartbeat', async () => {
    const base = await serve(buildApp());
    const response = await fetch(`${base}/api/v1/registry/services/payment-service/heartbeat`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({}),
    });
    expect(response.status).toBe(401);
  });

  it('deregisters a single instance', async () => {
    const base = await serve(buildApp());
    const response = await fetch(`${base}/api/v1/registry/services/payment-service?instanceId=p1`, { method: 'DELETE' });
    expect(response.status).toBe(200);
    expect((await response.json() as { data: { deregistered: boolean } }).data.deregistered).toBe(true);
  });

  it('deregisters every instance of a service when no instance id is given', async () => {
    const base = await serve(buildApp());
    const response = await fetch(`${base}/api/v1/registry/services/payment-service`, { method: 'DELETE' });
    expect(response.status).toBe(200);
    expect((await response.json() as { data: { instanceId: string } }).data.instanceId).toBe('all');
  });

  it('resolves discovery for a service', async () => {
    const base = await serve(buildApp());
    const response = await fetch(`${base}/api/v1/discovery/payment-service`);
    expect(response.status).toBe(200);
    const body = (await response.json()) as { data: { instances: unknown[]; selected: { instanceId: string } } };
    expect(body.data.instances).toHaveLength(1);
    expect(body.data.selected.instanceId).toBe('p1');
  });

  it('rejects an invalid discovery strategy', async () => {
    const base = await serve(buildApp());
    const response = await fetch(`${base}/api/v1/discovery/payment-service?strategy=MAGIC`);
    expect(response.status).toBe(400);
  });

  it('exposes the health summary', async () => {
    const base = await serve(buildApp());
    const response = await fetch(`${base}/api/v1/registry/health`);
    expect(response.status).toBe(200);
    expect((await response.json() as { data: { totalInstances: number } }).data.totalInstances).toBe(1);
  });

  it('triggers a manual probe sweep', async () => {
    const base = await serve(buildApp());
    const response = await fetch(`${base}/api/v1/registry/health/probe`, { method: 'POST' });
    expect(response.status).toBe(200);
    expect((await response.json() as { data: { probed: number } }).data.probed).toBe(1);
  });

  it('returns 404 for an unknown discovery target', async () => {
    const base = await serve(buildApp({
      serviceOverrides: {
        discover: vi.fn(async () => {
          throw new (await import('@orbit/core')).NotFoundError('Service', 'SERVICE_NOT_FOUND');
        }),
      },
    }));
    const response = await fetch(`${base}/api/v1/discovery/missing`);
    expect(response.status).toBe(404);
  });
});

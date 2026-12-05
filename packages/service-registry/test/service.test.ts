import { describe, expect, it, vi } from 'vitest';
import { LoadBalancer, createLogger } from '@orbit/core';
import { RedisDiscoveryCache, RegistryService } from '../src/service.js';
import type { RegistryRepository } from '../src/repository.js';
import type { ServiceInstanceRecord } from '../src/domain.js';
import { HealthProber, probeInstance } from '../src/health-prober.js';

const logger = createLogger({ serviceName: 'registry-test', instanceId: 'i', level: 'silent' });

function instance(overrides: Partial<ServiceInstanceRecord> = {}): ServiceInstanceRecord {
  return {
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
    lastLatencyMs: 5,
    metadata: {},
    registeredAt: new Date().toISOString(),
    lastHeartbeatAt: new Date().toISOString(),
    expiresAt: new Date(Date.now() + 60_000).toISOString(),
    status: 'ACTIVE',
    healthCheckPath: '/health',
    ...overrides,
  };
}

function repository(overrides: Partial<Record<keyof RegistryRepository, unknown>> = {}): RegistryRepository {
  return {
    register: vi.fn(async () => ({ instance: instance(), created: true })),
    heartbeat: vi.fn(async () => instance()),
    findById: vi.fn(async () => instance()),
    deleteInstance: vi.fn(async () => true),
    listServices: vi.fn(async () => ({ services: [], total: 0 })),
    getService: vi.fn(async () => ({ id: 's1', name: 'payment-service', displayName: null, description: null, owner: null, createdAt: new Date().toISOString(), updatedAt: new Date().toISOString(), instances: [instance()] })),
    discover: vi.fn(async () => [instance()]),
    probeTargets: vi.fn(async () => [instance()]),
    recordHealthCheck: vi.fn(async () => undefined),
    expireStaleInstances: vi.fn(async () => []),
    pruneHealthChecks: vi.fn(async () => 0),
    healthSummary: vi.fn(async () => ({ totalServices: 1, totalInstances: 1, byStatus: { HEALTHY: 1 } })),
    ...overrides,
  } as unknown as RegistryRepository;
}

const registerInput = {
  serviceName: 'payment-service',
  instanceId: 'p1',
  host: 'localhost',
  port: 8091,
  protocol: 'http' as const,
  basePath: '',
  version: '1.0.0',
  weight: 1,
  healthCheckPath: '/health',
  ttlSeconds: 45,
  metadata: { zone: 'a' },
};

describe('RegistryService', () => {
  it('registers an instance and invalidates the discovery cache', async () => {
    const cache = { get: vi.fn(async () => null), set: vi.fn(async () => undefined), invalidateService: vi.fn(async () => undefined) };
    const service = new RegistryService(repository(), logger, { cache });
    const result = await service.register(registerInput);
    expect(result.created).toBe(true);
    expect(cache.invalidateService).toHaveBeenCalledWith('payment-service');
  });

  it('applies the default TTL when the caller omits one', async () => {
    const repo = repository();
    const service = new RegistryService(repo, logger, { defaultTtlSeconds: 30 });
    await service.register({ ...registerInput, ttlSeconds: 0 });
    expect(repo.register).toHaveBeenCalledWith(expect.objectContaining({ ttlSeconds: 30 }));
  });

  it('raises a not-found error for an unknown heartbeat', async () => {
    const service = new RegistryService(repository({ heartbeat: vi.fn(async () => null) } as never), logger);
    await expect(service.heartbeat('missing', 'i', 45)).rejects.toThrow(/not found/);
  });

  it('raises a not-found error when deregistering an absent instance', async () => {
    const service = new RegistryService(repository({ deleteInstance: vi.fn(async () => false) } as never), logger);
    await expect(service.deregister('svc', 'nope')).rejects.toThrow(/not found/);
  });

  it('raises a not-found error for an unknown service', async () => {
    const service = new RegistryService(repository({ getService: vi.fn(async () => null) } as never), logger);
    await expect(service.get('missing')).rejects.toThrow(/not found/);
  });

  it('filters non-routable instances out of discovery', async () => {
    const repo = repository({
      discover: vi.fn(async () => [
        instance({ id: 'a' }),
        instance({ id: 'b', healthStatus: 'UNHEALTHY' }),
        instance({ id: 'c', status: 'EXPIRED' }),
        instance({ id: 'd', expiresAt: new Date(Date.now() - 1_000).toISOString() }),
      ]),
    } as never);

    const service = new RegistryService(repo, logger);
    const result = await service.discover('payment-service', { limit: 10 });
    expect(result.instances.map((item) => item.id)).toEqual(['a']);
    expect(result.selected?.id).toBe('a');
  });

  it('returns an empty selection when every instance is unhealthy', async () => {
    const repo = repository({ discover: vi.fn(async () => [instance({ healthStatus: 'UNHEALTHY' })]) } as never);
    const service = new RegistryService(repo, logger);
    const result = await service.discover('payment-service', { limit: 10 });
    expect(result.instances).toHaveLength(0);
    expect(result.selected).toBeNull();
  });

  it('honours the requested load balancing strategy', async () => {
    const repo = repository({
      discover: vi.fn(async () => [
        instance({ id: 'light', weight: 1 }),
        instance({ id: 'heavy', weight: 9 }),
      ]),
    } as never);
    const service = new RegistryService(repo, logger);
    const result = await service.discover('payment-service', { limit: 10, strategy: 'WEIGHTED_ROUND_ROBIN' });
    expect(result.strategy).toBe('WEIGHTED_ROUND_ROBIN');
    expect(result.selected?.id).toBe('heavy');
  });

  it('serves discovery from the cache when available', async () => {
    const cached = [instance({ id: 'cached' })];
    const cache = { get: vi.fn(async () => cached), set: vi.fn(async () => undefined), invalidateService: vi.fn(async () => undefined) };
    const repo = repository();
    const service = new RegistryService(repo, logger, { cache });

    const result = await service.discoverAll('payment-service', {});
    expect(result.map((item) => item.id)).toEqual(['cached']);
    expect(repo.discover).not.toHaveBeenCalled();
  });

  it('reports the health summary', async () => {
    const service = new RegistryService(repository(), logger);
    expect(await service.healthSummary()).toEqual({ totalServices: 1, totalInstances: 1, byStatus: { HEALTHY: 1 } });
  });
});

describe('RedisDiscoveryCache', () => {
  function fakeRedis() {
    const store = new Map<string, string>();
    return {
      store,
      get: vi.fn(async (key: string) => store.get(key) ?? null),
      set: vi.fn(async (key: string, value: string) => {
        store.set(key, value);
        return 'OK';
      }),
      del: vi.fn(async (...keys: string[]) => {
        let removed = 0;
        for (const key of keys) if (store.delete(key)) removed += 1;
        return removed;
      }),
      keys: vi.fn(async () => [...store.keys()]),
    };
  }

  it('stores and retrieves instances', async () => {
    const redis = fakeRedis();
    const cache = new RedisDiscoveryCache(redis as never);
    await cache.set('svc', [instance()]);
    const cached = await cache.get('svc');
    expect(cached).toHaveLength(1);
  });

  it('drops entries that are expired in the payload', async () => {
    const redis = fakeRedis();
    const cache = new RedisDiscoveryCache(redis as never);
    await cache.set('svc', [instance({ expiresAt: new Date(Date.now() - 1_000).toISOString() })]);
    expect(await cache.get('svc')).toEqual([]);
  });

  it('invalidates every key of a service', async () => {
    const redis = fakeRedis();
    const cache = new RedisDiscoveryCache(redis as never);
    await cache.set('svc', [instance()]);
    await cache.set('svc:v1', [instance()]);
    await cache.invalidateService('svc');
    expect(await cache.get('svc')).toBeNull();
  });

  it('swallows Redis failures so discovery still works', async () => {
    const broken = {
      get: async () => {
        throw new Error('redis down');
      },
      set: async () => {
        throw new Error('redis down');
      },
      del: async () => {
        throw new Error('redis down');
      },
      keys: async () => {
        throw new Error('redis down');
      },
    };
    const cache = new RedisDiscoveryCache(broken as never);
    await expect(cache.get('svc')).resolves.toBeNull();
    await expect(cache.set('svc', [])).resolves.toBeUndefined();
    await expect(cache.invalidateService('svc')).resolves.toBeUndefined();
  });
});

describe('HealthProber', () => {
  it('marks an instance HEALTHY after consecutive successful probes', async () => {
    vi.stubGlobal('fetch', async () => new Response('{"status":"UP"}', { status: 200 }));
    const repo = repository({
      probeTargets: vi.fn(async () => [instance({ healthStatus: 'UNKNOWN', consecutiveSuccesses: 1 })]),
    } as never);

    const prober = new HealthProber(repo, logger, { probe: { timeoutMs: 200 } });
    const report = await prober.sweep();
    expect(report.healthy).toBe(1);
    expect(repo.recordHealthCheck).toHaveBeenCalledWith(expect.objectContaining({ status: 'HEALTHY', consecutiveSuccesses: 2 }));
  });

  it('degrades an instance after a single failure and escalates on repetition', async () => {
    vi.stubGlobal('fetch', async () => new Response('', { status: 500 }));
    const repo = repository({
      probeTargets: vi.fn(async () => [instance({ healthStatus: 'HEALTHY', consecutiveFailures: 2 })]),
    } as never);

    const prober = new HealthProber(repo, logger, { probe: { timeoutMs: 200 } });
    await prober.sweep();
    expect(repo.recordHealthCheck).toHaveBeenCalledWith(expect.objectContaining({ status: 'UNHEALTHY', consecutiveFailures: 3 }));
  });

  it('records a timeout as a failure', async () => {
    vi.stubGlobal('fetch', async (_url: string, init: RequestInit) => {
      await new Promise((_resolve, reject) => {
        init.signal?.addEventListener('abort', () => reject(Object.assign(new Error('aborted'), { name: 'AbortError' })));
      });
      return new Response('', { status: 200 });
    });
    const repo = repository({ probeTargets: vi.fn(async () => [instance({ healthStatus: 'UNKNOWN' })]) } as never);
    const prober = new HealthProber(repo, logger, { probe: { timeoutMs: 30 } });
    await prober.sweep();
    expect(repo.recordHealthCheck).toHaveBeenCalledWith(expect.objectContaining({ status: 'DEGRADED' }));
  });

  it('expires stale instances on every sweep', async () => {
    const expire = vi.fn(async () => [{ serviceName: 'svc', instanceId: 'i' }]);
    const repo = repository({ probeTargets: vi.fn(async () => []), expireStaleInstances: expire } as never);
    const prober = new HealthProber(repo, logger);
    await prober.sweep();
    expect(expire).toHaveBeenCalled();
  });

  it('does not probe twice concurrently', async () => {
    let resolveProbe: () => void = () => undefined;
    const gate = new Promise<void>((resolve) => {
      resolveProbe = resolve;
    });
    vi.stubGlobal('fetch', async () => {
      await gate;
      return new Response('', { status: 200 });
    });
    const repo = repository({ probeTargets: vi.fn(async () => [instance({ healthStatus: 'UNKNOWN' })]) } as never);
    const prober = new HealthProber(repo, logger, { probe: { timeoutMs: 1_000 } });

    const first = prober.sweep();
    await new Promise((resolve) => setTimeout(resolve, 10));
    const second = await prober.sweep();
    expect(second.probed).toBe(0);
    resolveProbe();
    await first;
  });

  it('probes a real HTTP endpoint through probeInstance', async () => {
    vi.stubGlobal('fetch', async () => new Response('{"status":"UP"}', { status: 200 }));
    const result = await probeInstance(instance(), 500);
    expect(result.ok).toBe(true);
    expect(result.httpStatus).toBe(200);
    expect(result.latencyMs).toBeGreaterThanOrEqual(0);
  });

  it('reports a connection failure as unhealthy', async () => {
    vi.stubGlobal('fetch', async () => {
      throw Object.assign(new Error('connect ECONNREFUSED'), { code: 'ECONNREFUSED' });
    });
    const result = await probeInstance(instance(), 500);
    expect(result.ok).toBe(false);
    expect(result.error).toContain('ECONNREFUSED');
  });
});

describe('registry load balancer integration', () => {
  it('rotates between equally weighted instances', () => {
    const balancer = new LoadBalancer();
    const candidates = [
      { id: 'a', weight: 1 },
      { id: 'b', weight: 1 },
    ];
    const picks = Array.from({ length: 6 }, () => balancer.pick('ROUND_ROBIN', candidates)?.id);
    expect(new Set(picks).size).toBe(2);
  });
});

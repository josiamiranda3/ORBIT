import { describe, expect, it } from 'vitest';
import {
  HEALTH_THRESHOLDS,
  instanceBaseUrl,
  isRoutable,
  nextHealthStatus,
  registerServiceSchema,
  type ServiceInstanceRecord,
} from '../src/domain.js';
import { LoadBalancer, RoundRobinBalancer, WeightedRoundRobinBalancer } from '@orbit/core';

const base = {
  id: 'i1',
  serviceName: 'payment-service',
  instanceId: 'payment-1',
  host: 'localhost',
  port: 8091,
  protocol: 'http' as const,
  basePath: '',
  version: '1.0.0',
  weight: 1,
  healthStatus: 'HEALTHY' as const,
  healthCheckedAt: null,
  consecutiveFailures: 0,
  consecutiveSuccesses: 2,
  lastLatencyMs: 5,
  metadata: {},
  registeredAt: new Date().toISOString(),
  lastHeartbeatAt: new Date().toISOString(),
  expiresAt: new Date(Date.now() + 60_000).toISOString(),
  status: 'ACTIVE' as const,
  healthCheckPath: '/health',
} satisfies ServiceInstanceRecord;

describe('registry domain', () => {
  it('derives the instance base URL', () => {
    expect(instanceBaseUrl(base)).toBe('http://localhost:8091');
    expect(instanceBaseUrl({ ...base, basePath: '/api' })).toBe('http://localhost:8091/api');
    expect(instanceBaseUrl({ ...base, protocol: 'https', port: 443 })).toBe('https://localhost:443');
  });

  it('only routes to ACTIVE, unexpired, healthy or degraded instances', () => {
    expect(isRoutable(base)).toBe(true);
    expect(isRoutable({ ...base, healthStatus: 'DEGRADED' })).toBe(true);
    expect(isRoutable({ ...base, healthStatus: 'UNHEALTHY' })).toBe(false);
    expect(isRoutable({ ...base, healthStatus: 'UNKNOWN' })).toBe(false);
    expect(isRoutable({ ...base, status: 'EXPIRED' })).toBe(false);
    expect(isRoutable({ ...base, status: 'DEREGISTERED' })).toBe(false);
    expect(isRoutable({ ...base, expiresAt: new Date(Date.now() - 1_000).toISOString() })).toBe(false);
  });

  it('degrades after a single failure and only marks unhealthy on repeated failures', () => {
    const degraded = nextHealthStatus({ current: 'HEALTHY', probeOk: false, consecutiveFailures: 1, consecutiveSuccesses: 0 });
    expect(degraded).toBe('DEGRADED');

    const unhealthy = nextHealthStatus({ current: 'DEGRADED', probeOk: false, consecutiveFailures: HEALTH_THRESHOLDS.failuresToUnhealthy, consecutiveSuccesses: 0 });
    expect(unhealthy).toBe('UNHEALTHY');
  });

  it('requires consecutive successes before declaring HEALTHY again', () => {
    const firstSuccess = nextHealthStatus({ current: 'UNHEALTHY', probeOk: true, consecutiveFailures: 0, consecutiveSuccesses: 1 });
    expect(firstSuccess).toBe('UNHEALTHY');
    const recovered = nextHealthStatus({ current: 'UNHEALTHY', probeOk: true, consecutiveFailures: 0, consecutiveSuccesses: 2 });
    expect(recovered).toBe('HEALTHY');
  });

  it('validates registration payloads', () => {
    const valid = registerServiceSchema.safeParse({ serviceName: 'payment-service', instanceId: 'p1', host: 'localhost', port: 8091 });
    expect(valid.success).toBe(true);

    expect(registerServiceSchema.safeParse({ serviceName: 'Payment', instanceId: 'p1', host: 'localhost', port: 8091 }).success).toBe(false);
    expect(registerServiceSchema.safeParse({ serviceName: 'payment-service', instanceId: 'p 1', host: 'localhost', port: 8091 }).success).toBe(false);
    expect(registerServiceSchema.safeParse({ serviceName: 'payment-service', instanceId: 'p1', host: 'localhost', port: 70_000 }).success).toBe(false);
    expect(registerServiceSchema.safeParse({ serviceName: 'payment-service', instanceId: 'p1', host: 'localhost', port: 8091, protocol: 'ftp' }).success).toBe(false);
  });

  it('rejects oversized metadata', () => {
    const metadata = Object.fromEntries(Array.from({ length: 40 }, (_value, index) => [`k${index}`, 'v']));
    const result = registerServiceSchema.safeParse({ serviceName: 'payment-service', instanceId: 'p1', host: 'localhost', port: 8091, metadata });
    expect(result.success).toBe(false);
  });
});

describe('registry load balancing helpers', () => {
  it('round robins across instances', () => {
    const balancer = new RoundRobinBalancer();
    const candidates = [{ id: 'a', weight: 1 }, { id: 'b', weight: 1 }];
    const picks = Array.from({ length: 4 }, () => balancer.pick(candidates)?.id);
    expect(picks).toEqual(['a', 'b', 'a', 'b']);
  });

  it('spreads a heavy instance between light ones', () => {
    const balancer = new WeightedRoundRobinBalancer();
    const candidates = [
      { id: 'heavy', weight: 4 },
      { id: 'light', weight: 1 },
    ];
    const picks = Array.from({ length: 5 }, () => balancer.pick(candidates)?.id);
    expect(picks.filter((id) => id === 'heavy')).toHaveLength(4);
  });

  it('returns undefined when there is nothing to pick', () => {
    expect(new LoadBalancer().pick('ROUND_ROBIN', [])).toBeUndefined();
  });
});

/**
 * Upstream discovery client.
 *
 * The gateway resolves service instances from the registry and caches them for
 * a short TTL with a stale-while-revalidate fallback: if the registry is
 * unreachable, the last known healthy set is used until `staleTtlMs` expires.
 * This keeps the data plane independent from the control plane during a
 * registry outage without ever routing to an instance known to be dead.
 */
import type { Logger } from 'pino';
import { UpstreamError, type CircuitBreakerRegistry, type CircuitBreaker } from '@orbit/core';
import type { UpstreamInstance } from './domain.js';

export interface RegistryDiscoveryConfig {
  registryUrl: string;
  cacheTtlMs: number;
  staleTtlMs: number;
  requestTimeoutMs: number;
  serviceAuthHeader: () => string;
  logger: Logger;
  breakers: CircuitBreakerRegistry;
}

interface CacheEntry {
  instances: UpstreamInstance[];
  fetchedAt: number;
}

interface RegistryDiscoveryResponse {
  data: {
    service: string;
    instances: Array<{
      id: string;
      serviceName: string;
      instanceId: string;
      protocol: string;
      host: string;
      port: number;
      basePath: string;
      weight: number;
      healthStatus: string;
      version: string;
    }>;
    selected: unknown;
  };
}

export class DiscoveryClient {
  private readonly config: RegistryDiscoveryConfig;
  private readonly cache = new Map<string, CacheEntry>();
  private readonly inFlight = new Map<string, Promise<UpstreamInstance[]>>();

  public constructor(config: RegistryDiscoveryConfig) {
    this.config = config;
  }

  private breaker(): CircuitBreaker {
    return this.config.breakers.get('service-registry');
  }

  /**
   * Returns routable instances for a service. Throws UpstreamError when the
   * registry is unreachable AND no stale data exists.
   */
  public async resolve(serviceName: string): Promise<UpstreamInstance[]> {
    const now = Date.now();
    const entry = this.cache.get(serviceName);
    if (entry && now - entry.fetchedAt < this.config.cacheTtlMs) {
      return entry.instances;
    }

    // Collapse concurrent refreshes into a single registry call.
    const existing = this.inFlight.get(serviceName);
    if (existing) return existing;

    const promise = this.fetch(serviceName)
      .then((instances) => {
        this.cache.set(serviceName, { instances, fetchedAt: Date.now() });
        return instances;
      })
      .catch((error: unknown) => {
        const stale = this.cache.get(serviceName);
        if (stale && now - stale.fetchedAt < this.config.staleTtlMs) {
          this.config.logger.warn(
            { event: 'gateway.discovery.stale', service: serviceName, age_ms: now - stale.fetchedAt },
            'registry unavailable; using stale discovery data',
          );
          return stale.instances;
        }
        throw error;
      })
      .finally(() => {
        this.inFlight.delete(serviceName);
      });

    this.inFlight.set(serviceName, promise);
    return promise;
  }

  private async fetch(serviceName: string): Promise<UpstreamInstance[]> {
    const breaker = this.breaker();
    return breaker.execute(async () => {
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), this.config.requestTimeoutMs);
      try {
        const response = await fetch(`${this.config.registryUrl.replace(/\/$/, '')}/api/v1/discovery/${encodeURIComponent(serviceName)}`, {
          headers: {
            accept: 'application/json',
            'x-service-auth': this.config.serviceAuthHeader(),
          },
          signal: controller.signal,
        });
        if (response.status === 404) {
          this.cache.delete(serviceName);
          throw new UpstreamError(`Service "${serviceName}" is not registered`, { serviceName, status: 404 });
        }
        if (!response.ok) {
          throw new UpstreamError(`Registry discovery failed with HTTP ${response.status}`, { serviceName, status: response.status });
        }
        const body = (await response.json()) as RegistryDiscoveryResponse;
        const instances = (body.data?.instances ?? []).map((instance) => ({
          id: instance.id,
          serviceName: instance.serviceName,
          instanceId: instance.instanceId,
          baseUrl: `${instance.protocol}://${instance.host}:${instance.port}${instance.basePath || ''}`,
          weight: instance.weight,
          healthStatus: instance.healthStatus,
          version: instance.version,
        }));
        return instances;
      } finally {
        clearTimeout(timer);
      }
    });
  }

  /** Drops a cached instance after a connection-level failure. */
  public evictInstance(serviceName: string, instanceId: string): void {
    const entry = this.cache.get(serviceName);
    if (!entry) return;
    this.cache.set(serviceName, { instances: entry.instances.filter((instance) => instance.id !== instanceId), fetchedAt: entry.fetchedAt });
  }

  public invalidate(serviceName?: string): void {
    if (serviceName) this.cache.delete(serviceName);
    else this.cache.clear();
  }

  public cacheStats(): { services: number; instances: number } {
    let instances = 0;
    for (const entry of this.cache.values()) instances += entry.instances.length;
    return { services: this.cache.size, instances };
  }
}

/**
 * Registry service layer: the only place that combines domain rules,
 * persistence and cache invalidation.
 */
import { NotFoundError, withDeadline } from '@orbit/core';
import type { Logger as PinoLogger } from 'pino';
import {
  isRoutable,
  type DiscoveryQuery,
  type HealthStatus,
  type RegisterServiceInput,
  type ServiceInstanceRecord,
  type ServiceRecord,
} from './domain.js';
import type { RegistryRepository } from './repository.js';
import { LoadBalancer, type LoadBalancingStrategy } from '@orbit/core';

export interface DiscoveryCache {
  get(key: string): Promise<ServiceInstanceRecord[] | null>;
  set(key: string, value: ServiceInstanceRecord[], ttlSeconds: number): Promise<void>;
  invalidateService(serviceName: string): Promise<void>;
}

/** Redis-backed cache with namespace-per-service invalidation. */
export class RedisDiscoveryCache implements DiscoveryCache {
  private readonly redis: { get(key: string): Promise<string | null>; set(key: string, value: string, mode: 'EX', ttl: number): Promise<unknown>; del(...keys: string[]): Promise<number>; keys(pattern: string): Promise<string[]> };
  private readonly prefix: string;
  private readonly ttlSeconds: number;

  public constructor(redis: RedisDiscoveryCache['redis'], options: { prefix?: string; ttlSeconds?: number } = {}) {
    this.redis = redis;
    this.prefix = options.prefix ?? 'orbit:discovery';
    this.ttlSeconds = options.ttlSeconds ?? 5;
  }

  private key(serviceName: string): string {
    return `${this.prefix}:${serviceName}`;
  }

  public async get(key: string): Promise<ServiceInstanceRecord[] | null> {
    try {
      // Bounded: a hung Redis must fail into the cache-miss path, not stall discovery.
      const raw = await withDeadline(this.redis.get(this.key(key)), 250, 'redis discovery cache get');
      if (!raw) return null;
      const parsed = JSON.parse(raw) as ServiceInstanceRecord[];
      // Defense in depth: never serve an entry that has expired in the DB even
      // if Redis still holds it (clock skew, failed invalidation).
      const now = Date.now();
      const fresh = parsed.filter((instance) => Date.parse(instance.expiresAt) > now && isRoutable(instance, now));
      return fresh.length === parsed.length ? parsed : fresh;
    } catch {
      return null;
    }
  }

  public async set(key: string, value: ServiceInstanceRecord[], ttlSeconds?: number): Promise<void> {
    try {
      await withDeadline(this.redis.set(this.key(key), JSON.stringify(value), 'EX', ttlSeconds ?? this.ttlSeconds), 250, 'redis discovery cache set');
    } catch {
      /* cache is best-effort; a Redis outage must not break discovery */
    }
  }

  public async invalidateService(serviceName: string): Promise<void> {
    try {
      // Bounded: invalidation runs on the registration/heartbeat path, so a hung
      // Redis must not block a service from registering.
      await withDeadline(this.redis.del(this.key(serviceName)), 250, 'redis discovery cache del');
      const stale = await withDeadline(this.redis.keys(`${this.prefix}:${serviceName}:*`), 250, 'redis discovery cache keys');
      if (stale.length > 0) await withDeadline(this.redis.del(...stale), 250, 'redis discovery cache del stale');
    } catch {
      /* ignore */
    }
  }
}

export class RegistryService {
  private readonly repository: RegistryRepository;
  private readonly cache: DiscoveryCache | undefined;
  private readonly logger: PinoLogger;
  private readonly loadBalancer = new LoadBalancer();
  private readonly defaultTtlSeconds: number;
  private readonly cacheTtlSeconds: number;

  public constructor(repository: RegistryRepository, logger: PinoLogger, options: { cache?: DiscoveryCache; defaultTtlSeconds?: number; cacheTtlSeconds?: number } = {}) {
    this.repository = repository;
    this.logger = logger;
    this.cache = options.cache;
    this.defaultTtlSeconds = options.defaultTtlSeconds ?? 45;
    this.cacheTtlSeconds = options.cacheTtlSeconds ?? 5;
  }

  public async register(input: RegisterServiceInput): Promise<{ instance: ServiceInstanceRecord; created: boolean }> {
    const result = await this.repository.register({
      ...input,
      ttlSeconds: input.ttlSeconds || this.defaultTtlSeconds,
    });
    await this.cache?.invalidateService(input.serviceName);
    this.logger.info(
      {
        event: 'registry.instance.registered',
        service: input.serviceName,
        instance: input.instanceId,
        target: `${input.protocol}://${input.host}:${input.port}`,
        created: result.created,
      },
      'service instance registered',
    );
    return result;
  }

  public async heartbeat(serviceName: string, instanceKey: string, ttlSeconds: number, healthCheckPath?: string): Promise<ServiceInstanceRecord> {
    const instance = await this.repository.heartbeat(serviceName, instanceKey, ttlSeconds || this.defaultTtlSeconds, healthCheckPath);
    if (!instance) throw new NotFoundError('Service instance', 'INSTANCE_NOT_FOUND');
    await this.cache?.invalidateService(serviceName);
    return instance;
  }

  public async deregister(serviceName: string, instanceKey: string): Promise<void> {
    const removed = await this.repository.deleteInstance(serviceName, instanceKey);
    if (!removed) throw new NotFoundError('Service instance', 'INSTANCE_NOT_FOUND');
    await this.cache?.invalidateService(serviceName);
    this.logger.info({ event: 'registry.instance.deregistered', service: serviceName, instance: instanceKey }, 'service instance deregistered');
  }

  public async list(params: Parameters<RegistryRepository['listServices']>[0]): Promise<{ services: ServiceRecord[]; total: number }> {
    return this.repository.listServices(params);
  }

  public async get(serviceName: string): Promise<ServiceRecord> {
    const service = await this.repository.getService(serviceName);
    if (!service) throw new NotFoundError('Service', 'SERVICE_NOT_FOUND');
    return service;
  }

  public async discover(serviceName: string, query: DiscoveryQuery & { strategy?: LoadBalancingStrategy }): Promise<{
    service: string;
    strategy: LoadBalancingStrategy;
    instances: ServiceInstanceRecord[];
    selected: ServiceInstanceRecord | null;
  }> {
    const strategy: LoadBalancingStrategy = query.strategy ?? 'WEIGHTED_ROUND_ROBIN';
    const cacheKey = `${serviceName}:${query.version ?? '*'}:${query.protocol ?? '*'}:${query.limit}`;

    let instances = await this.cache?.get(cacheKey);
    if (!instances) {
      const found = await this.repository.discover(serviceName, { version: query.version, protocol: query.protocol, limit: query.limit });
      if (found === null) throw new NotFoundError('Service', 'SERVICE_NOT_FOUND');
      instances = found;
      await this.cache?.set(cacheKey, instances, this.cacheTtlSeconds);
    }

    const routable = instances.filter((instance) => isRoutable(instance));
    const selected = this.loadBalancer.pick(strategy, routable) ?? null;

    return { service: serviceName, strategy, instances: routable, selected };
  }

  /** Returns instances without load balancing (used by the gateway's own LB). */
  public async discoverAll(serviceName: string, query: { version?: string; protocol?: string; limit?: number }): Promise<ServiceInstanceRecord[]> {
    const cacheKey = `${serviceName}:${query.version ?? '*'}:${query.protocol ?? '*'}:${query.limit ?? 20}`;
    const cached = await this.cache?.get(cacheKey);
    if (cached) return cached.filter((instance) => isRoutable(instance));
    const found = await this.repository.discover(serviceName, { version: query.version, protocol: query.protocol, limit: query.limit ?? 20 });
    if (found === null) throw new NotFoundError('Service', 'SERVICE_NOT_FOUND');
    await this.cache?.set(cacheKey, found, this.cacheTtlSeconds);
    return found.filter((instance) => isRoutable(instance));
  }

  public async healthSummary(): Promise<{ totalServices: number; totalInstances: number; byStatus: Record<string, number> }> {
    return this.repository.healthSummary();
  }

  public async recordHealth(instanceId: string, serviceName: string, status: HealthStatus, latencyMs: number | null, httpStatus: number | null, error: string | null, failures: number, successes: number): Promise<void> {
    await this.repository.recordHealthCheck({ instanceId, serviceName, status, latencyMs, httpStatus, error, consecutiveFailures: failures, consecutiveSuccesses: successes });
    await this.cache?.invalidateService(serviceName);
  }
}

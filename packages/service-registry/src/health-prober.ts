/**
 * Health prober.
 *
 * Design constraints (see docs/SERVICE_REGISTRY.md):
 * - Probes run with a hard timeout and limited concurrency so a burst of slow
 *   instances cannot exhaust the registry's sockets.
 * - Each instance is probed by exactly one registry instance at a time, using a
 *   Redis-based short lock so the health counters stay meaningful when the
 *   registry itself is scaled out.
 * - A probe result never mutates routing eligibility directly; it feeds the
 *   explicit health state machine in domain.ts.
 */
import type { Logger } from 'pino';
import { DistributedLock, type LockBackend, type Metrics } from '@orbit/core';
import { HEALTH_STATUSES, HEALTH_THRESHOLDS, nextHealthStatus, type HealthStatus, type ServiceInstanceRecord } from './domain.js';
import type { RegistryRepository } from './repository.js';

export interface ProbeResult {
  ok: boolean;
  httpStatus: number | null;
  latencyMs: number | null;
  error: string | null;
}

export interface ProbeOptions {
  timeoutMs?: number;
  concurrency?: number;
  /** Treat 2xx and 3xx-4xx below this threshold as healthy. 500 marks failure. */
  unhealthyStatusThreshold?: number;
}

const DEFAULT_PROBE_TIMEOUT_MS = 2_000;
const DEFAULT_CONCURRENCY = 8;

export async function probeInstance(instance: ServiceInstanceRecord, timeoutMs = DEFAULT_PROBE_TIMEOUT_MS): Promise<ProbeResult> {
  const url = `${instance.protocol}://${instance.host}:${instance.port}${instance.healthCheckPath || '/health'}`;
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  const startedAt = performance.now();

  try {
    const response = await fetch(url, {
      method: 'GET',
      signal: controller.signal,
      headers: {
        accept: 'application/json',
        'x-orbit-health-probe': 'registry',
        'x-correlation-id': `probe-${instance.id}`,
      },
    });
    const latencyMs = Math.round(performance.now() - startedAt);
    // Drain the body so the socket is released back to the agent.
    await response.text().catch(() => '');
    return {
      ok: response.status >= 200 && response.status < 400,
      httpStatus: response.status,
      latencyMs,
      error: response.status >= 400 ? `HTTP ${response.status}` : null,
    };
  } catch (error) {
    const latencyMs = Math.round(performance.now() - startedAt);
    const isAbort = error instanceof Error && (error.name === 'AbortError' || controller.signal.aborted);
    return {
      ok: false,
      httpStatus: null,
      latencyMs,
      error: isAbort ? `timeout after ${timeoutMs}ms` : error instanceof Error ? error.message : 'unknown probe error',
    };
  } finally {
    clearTimeout(timer);
  }
}

export class HealthProber {
  private readonly repository: RegistryRepository;
  private readonly logger: Logger;
  private readonly lock: DistributedLock | undefined;
  private readonly options: Required<ProbeOptions>;
  private timer: NodeJS.Timeout | undefined;
  private running = false;

  private readonly metrics: Metrics | undefined;

  public constructor(repository: RegistryRepository, logger: Logger, options: { lockBackend?: LockBackend; probe?: ProbeOptions; metrics?: Metrics } = {}) {
    this.repository = repository;
    this.logger = logger;
    this.metrics = options.metrics;
    this.options = {
      timeoutMs: options.probe?.timeoutMs ?? DEFAULT_PROBE_TIMEOUT_MS,
      concurrency: options.probe?.concurrency ?? DEFAULT_CONCURRENCY,
      unhealthyStatusThreshold: options.probe?.unhealthyStatusThreshold ?? 400,
    };
    this.lock = options.lockBackend ? new DistributedLock(options.lockBackend) : undefined;
  }

  /** Runs one full sweep. Exposed for tests and for the manual trigger endpoint. */
  public async sweep(): Promise<{ probed: number; healthy: number; degraded: number; unhealthy: number; skipped: number }> {
    if (this.running) return { probed: 0, healthy: 0, degraded: 0, unhealthy: 0, skipped: 0 };
    this.running = true;
    const startedAt = Date.now();

    try {
      const targets = await this.repository.probeTargets();
      let healthy = 0;
      let degraded = 0;
      let unhealthy = 0;
      let skipped = 0;

      const queue = [...targets];
      const workers = Array.from({ length: Math.min(this.options.concurrency, queue.length) }, async () => {
        while (queue.length > 0) {
          const instance = queue.shift();
          if (!instance) return;

          const lockKey = `health-probe:${instance.id}`;
          let handle: Awaited<ReturnType<DistributedLock['acquire']>> = null;
          if (this.lock) {
            handle = await this.lock.acquire(lockKey, { ttlMs: this.options.timeoutMs + 1_000 });
            if (!handle) {
              // Another registry instance is already probing this target.
              skipped += 1;
              continue;
            }
          }

          try {
            const result = await probeInstance(instance, this.options.timeoutMs);
            const consecutiveSuccesses = result.ok ? instance.consecutiveSuccesses + 1 : 0;
            const consecutiveFailures = result.ok ? 0 : instance.consecutiveFailures + 1;
            const status: HealthStatus = nextHealthStatus({
              current: instance.healthStatus,
              probeOk: result.ok,
              consecutiveFailures,
              consecutiveSuccesses,
            });

            await this.repository.recordHealthCheck({
              instanceId: instance.id,
              serviceName: instance.serviceName,
              status,
              latencyMs: result.latencyMs,
              httpStatus: result.httpStatus,
              error: result.error,
              consecutiveFailures,
              consecutiveSuccesses,
            });

            if (status !== instance.healthStatus) {
              this.logger.warn(
                {
                  event: 'registry.health.transition',
                  service: instance.serviceName,
                  instance: instance.instanceId,
                  from: instance.healthStatus,
                  to: status,
                  latency_ms: result.latencyMs,
                  // Thresholds are part of the domain rule set, log them so an
                  // operator can tell why a transition happened.
                  thresholds: HEALTH_THRESHOLDS,
                },
                'instance health status changed',
              );
            }

            if (status === 'HEALTHY') healthy += 1;
            else if (status === 'DEGRADED') degraded += 1;
            else unhealthy += 1;

            // Publish the per-instance health state so the fleet can be
            // observed without querying the database. The previous status label
            // is cleared so a transition does not leave a stale series at 1.
            if (this.metrics) {
              for (const candidate of HEALTH_STATUSES) {
                this.metrics.serviceHealthStatus.set(
                  { service_name: instance.serviceName, instance_id: instance.instanceId, status: candidate },
                  candidate === status ? 1 : 0,
                );
              }
            }
          } finally {
            if (this.lock && handle) await this.lock.release(handle).catch(() => undefined);
          }
        }
      });

      await Promise.all(workers);

      // Fleet-level gauge: how many instances exist per health state. Emitted
      // after the sweep so the value matches the transition that just happened.
      if (this.metrics) {
        const summary = await this.repository.healthSummary();
        for (const status of HEALTH_STATUSES) {
          this.metrics.serviceInstancesRegistered.set({ service_name: '*', status }, summary.byStatus[status] ?? 0);
        }
      }

      const expired = await this.repository.expireStaleInstances();
      if (expired.length > 0) {
        this.logger.warn({ event: 'registry.instances.expired', count: expired.length, services: expired.map((item) => item.serviceName) }, 'instances expired');
      }

      return { probed: targets.length - skipped, healthy, degraded, unhealthy, skipped };
    } finally {
      this.running = false;
      this.logger.debug({ event: 'registry.health.sweep', duration_ms: Date.now() - startedAt }, 'health sweep finished');
    }
  }

  public start(intervalMs: number): void {
    if (this.timer) return;
    // Jitter the first sweep so a fleet of registries does not probe in lockstep.
    const initialDelay = Math.floor(Math.random() * Math.min(intervalMs, 2_000));
    setTimeout(() => {
      void this.sweep().catch((error: unknown) => {
        this.logger.error({ event: 'registry.health.sweep_failed', err: error }, 'health sweep failed');
      });
    }, initialDelay).unref();

    this.timer = setInterval(() => {
      void this.sweep().catch((error: unknown) => {
        this.logger.error({ event: 'registry.health.sweep_failed', err: error }, 'health sweep failed');
      });
    }, intervalMs);
    this.timer.unref();
  }

  public stop(): void {
    if (this.timer) clearInterval(this.timer);
    this.timer = undefined;
  }
}

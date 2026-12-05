/**
 * Upstream service invoker used by the orchestration engine.
 *
 * - Resolves instances through the registry (with the same circuit breaker the
 *   gateway uses for that service, so both data paths share one failure view).
 * - Emits the required correlation/tracing headers.
 * - Applies a hard timeout and *no* implicit retry: the caller decides, because
 *   the workflow definition carries the retry policy per step.
 */
import type { Logger } from 'pino';
import {
  CircuitOpenError,
  TimeoutError,
  UpstreamError,
  getContext,
  type CircuitBreakerRegistry,
} from '@orbit/core';

export interface InvokeRequest {
  service: string;
  method: 'GET' | 'POST' | 'PUT' | 'PATCH' | 'DELETE';
  path: string;
  body?: unknown;
  timeoutMs: number;
  headers?: Record<string, string>;
  correlationId: string;
  idempotencyKey?: string | undefined;
}

export interface InvokeResult {
  status: number;
  body: unknown;
  latencyMs: number;
  instanceId: string;
  baseUrl: string;
}

export interface ServiceLocator {
  resolve(serviceName: string): Promise<Array<{ id: string; instanceId: string; baseUrl: string; weight: number }>>;
}

export interface ServiceInvokerDeps {
  locator: ServiceLocator;
  breakers: CircuitBreakerRegistry;
  logger: Logger;
  /** Signs internal requests so downstream services can verify the caller. */
  signRequest: (method: string, path: string, body?: string) => string;
}

export class ServiceInvoker {
  private readonly locator: ServiceLocator;
  private readonly breakers: CircuitBreakerRegistry;
  private readonly logger: Logger;
  private readonly signRequest: ServiceInvokerDeps['signRequest'];
  private readonly cursor = new Map<string, number>();

  public constructor(deps: ServiceInvokerDeps) {
    this.locator = deps.locator;
    this.breakers = deps.breakers;
    this.logger = deps.logger;
    this.signRequest = deps.signRequest;
  }

  /** Picks a round-robin instance; callers may exclude instances that just failed. */
  public async pickInstance(service: string, exclude: ReadonlySet<string> = new Set()): Promise<{ id: string; instanceId: string; baseUrl: string }> {
    const instances = await this.locator.resolve(service);
    const eligible = instances.filter((instance) => !exclude.has(instance.id));
    const pool = eligible.length > 0 ? eligible : instances;
    if (pool.length === 0) throw new UpstreamError(`No instances available for service "${service}"`, { service });

    const index = (this.cursor.get(service) ?? 0) % pool.length;
    this.cursor.set(service, (this.cursor.get(service) ?? 0) + 1);
    const chosen = pool[index];
    if (!chosen) throw new UpstreamError(`No instances available for service "${service}"`, { service });
    return { id: chosen.id, instanceId: chosen.instanceId, baseUrl: chosen.baseUrl };
  }

  public async invoke(request: InvokeRequest): Promise<InvokeResult> {
    const breaker = this.breakers.get(request.service);
    const target = await this.pickInstance(request.service, new Set());
    const context = getContext();
    const startedAt = Date.now();

    return breaker.execute(async () => {
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), request.timeoutMs);

      const headers: Record<string, string> = {
        accept: 'application/json',
        'content-type': 'application/json',
        'x-request-id': context?.requestId ?? request.correlationId,
        'x-correlation-id': request.correlationId,
        'x-orbit-orchestrator': 'true',
        'x-orbit-target-instance': target.instanceId,
        ...(request.headers ?? {}),
      };
      if (request.idempotencyKey) headers['idempotency-key'] = request.idempotencyKey;
      if (context?.traceId) headers['traceparent'] = `00-${context.traceId}-${(context.spanId ?? '0000000000000000')}-01`;

      // Sign the exact bytes that will be sent: the downstream verifier hashes
      // the raw body, so serialisation must happen once, before signing.
      const serializedBody = request.body === undefined ? undefined : JSON.stringify(request.body);
      headers['x-service-auth'] = this.signRequest(request.method, request.path, serializedBody);

      try {
        const response = await fetch(`${target.baseUrl.replace(/\/$/, '')}${request.path}`, {
          method: request.method,
          headers,
          body: serializedBody,
          signal: controller.signal,
        });

        const raw = await response.text();
        let body: unknown = undefined;
        if (raw.length > 0) {
          try {
            body = JSON.parse(raw);
          } catch {
            body = raw;
          }
        }

        const latencyMs = Date.now() - startedAt;
        if (response.status >= 500) {
          throw new UpstreamError(`Service "${request.service}" returned HTTP ${response.status}`, {
            service: request.service,
            status: response.status,
            body,
          });
        }

        this.logger.info(
          {
            event: 'orchestrator.invoke',
            service: request.service,
            path: request.path,
            method: request.method,
            status: response.status,
            duration_ms: latencyMs,
            instance: target.instanceId,
          },
          'service invoked',
        );

        return { status: response.status, body, latencyMs, instanceId: target.instanceId, baseUrl: target.baseUrl };
      } catch (error) {
        if (controller.signal.aborted) {
          throw new TimeoutError(`Service "${request.service}" did not respond within ${request.timeoutMs}ms`, {
            service: request.service,
            timeoutMs: request.timeoutMs,
          });
        }
        if (error instanceof CircuitOpenError) throw error;
        throw error;
      } finally {
        clearTimeout(timer);
      }
    });
  }
}

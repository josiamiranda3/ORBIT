/**
 * Gateway request execution engine.
 *
 * Per-request flow:
 *   1. Resolve instances (DiscoveryClient, cached).
 *   2. Pick an upstream with the route's load balancing strategy, tracking
 *      in-flight requests for LEAST_CONNECTIONS.
 *   3. Apply the per-service circuit breaker (fail fast when open).
 *   4. Forward with a hard timeout, propagating correlation/trace headers.
 *   5. On retryable failure and a safe method, retry on a *different* instance
 *      with exponential backoff + jitter.
 *
 * Retry amplification is avoided by making the gateway the only retrying layer
 * for proxied calls: downstream services do not retry inbound requests, and the
 * orchestrator sets `maxAttempts: 1` on steps whose idempotency is not proven.
 */
import type { Logger } from 'pino';
import {
  CircuitOpenError,
  TimeoutError,
  UpstreamError,
  ValidationError,
  computeBackoffDelay,
  getContext,
  type CircuitBreakerRegistry,
  type LoadBalancer,
  type Metrics,
} from '@orbit/core';
import type { RouteRecord, UpstreamInstance } from './domain.js';
import { resolveUpstreamPath } from './domain.js';
import type { DiscoveryClient } from './discovery-client.js';

export interface ProxyRequest {
  method: string;
  path: string;
  search: string;
  headers: Record<string, string | string[] | undefined>;
  body: Buffer | undefined;
  clientIp: string | undefined;
}

export interface ProxyResponse {
  status: number;
  headers: Record<string, string>;
  body: Buffer;
  upstream: { service: string; instanceId: string };
  attempts: number;
  durationMs: number;
}

export interface ProxyEngineConfig {
  discovery: DiscoveryClient;
  loadBalancer: LoadBalancer;
  breakers: CircuitBreakerRegistry;
  metrics: Metrics;
  logger: Logger;
  /** Headers that must never be forwarded upstream. */
  hopByHopHeaders: string[];
  /** Headers from the client that must not reach upstream services. */
  blockedRequestHeaders: string[];
}

const IDEMPOTENT_METHODS = new Set(['GET', 'HEAD', 'OPTIONS', 'PUT', 'DELETE']);

export class ProxyEngine {
  private readonly config: ProxyEngineConfig;
  private readonly inFlight = new Map<string, number>();

  public constructor(config: ProxyEngineConfig) {
    this.config = config;
  }

  public inFlightCount(instanceId: string): number {
    return this.inFlight.get(instanceId) ?? 0;
  }

  /**
   * Executes a proxied request. The route's retry policy governs retries; for
   * non-idempotent methods retries are disabled unless an idempotency key was
   * supplied by the caller (which makes the operation safe to repeat).
   */
  public async execute(route: RouteRecord, request: ProxyRequest, options: { idempotent?: boolean } = {}): Promise<ProxyResponse> {
    const startedAt = Date.now();
    const instances = await this.config.discovery.resolve(route.targetService);
    if (instances.length === 0) {
      throw new UpstreamError(`No healthy instances available for "${route.targetService}"`, { service: route.targetService });
    }

    const canRetry = (IDEMPOTENT_METHODS.has(request.method.toUpperCase()) || options.idempotent === true) && route.retryPolicy.maxAttempts > 1;
    const maxAttempts = canRetry ? route.retryPolicy.maxAttempts : 1;

    const tried = new Set<string>();
    let lastError: unknown;

    for (let attempt = 1; attempt <= maxAttempts; attempt += 1) {
      const candidates = instances.filter((instance) => !tried.has(instance.id));
      const pool = candidates.length > 0 ? candidates : instances;
      const target = this.config.loadBalancer.pick(route.loadBalancer, pool, (candidate) => this.inFlightCount(candidate.id));
      if (!target) break;
      tried.add(target.id);

      const breaker = this.config.breakers.get(route.targetService);
      const upstreamPath = resolveUpstreamPath(route, request.path, request.search);

      try {
        const result = await breaker.execute(() => this.forward(target, route, request, upstreamPath));
        this.config.metrics.gatewayRequestsTotal.inc({
          method: request.method,
          route: route.name,
          status: String(result.status),
          service: route.targetService,
        });
        this.config.metrics.gatewayRequestDuration.observe(
          { method: request.method, route: route.name, service: route.targetService },
          (Date.now() - startedAt) / 1000,
        );
        this.config.metrics.observeCircuitState(route.targetService, breaker.getState());
        return { ...result, attempts: attempt, durationMs: Date.now() - startedAt };
      } catch (error) {
        lastError = error;
        this.config.metrics.observeCircuitState(route.targetService, breaker.getState());
        this.config.metrics.serviceRequestErrorsTotal.inc({
          service: route.targetService,
          operation: `${request.method} ${route.name}`,
          error_code: (error as { code?: string }).code ?? 'UNKNOWN',
        });

        if (error instanceof CircuitOpenError) {
          // Do not retry into an open circuit; another instance shares the same
          // breaker, so the failure is service-wide rather than instance-local.
          throw error;
        }
        if (error instanceof ValidationError) throw error;

        // Connection-level failures suggest the instance is gone: drop it from
        // the cache so subsequent requests re-resolve.
        const failureCode = (error as { code?: string }).code;
        if (failureCode === 'ECONNREFUSED' || failureCode === 'ENOTFOUND' || failureCode === 'EHOSTUNREACH') {
          this.config.discovery.evictInstance(route.targetService, target.id);
        }

        if (attempt < maxAttempts) {
          const delay = computeBackoffDelay(attempt, route.retryPolicy);
          this.config.logger.warn(
            {
              event: 'gateway.upstream.retry',
              service: route.targetService,
              instance: target.instanceId,
              attempt,
              delay_ms: delay,
              error_code: failureCode,
            },
            'retrying upstream request',
          );
          await sleep(delay);
        }
      }
    }

    this.config.metrics.gatewayRequestsTotal.inc({
      method: request.method,
      route: route.name,
      status: '502',
      service: route.targetService,
    });
    if (lastError instanceof TimeoutError) throw lastError;
    if (lastError instanceof CircuitOpenError) throw lastError;
    throw new UpstreamError(
      `Upstream request to "${route.targetService}" failed`,
      { service: route.targetService, attempts: maxAttempts, reason: errorReason(lastError) },
    );
  }

  private async forward(target: UpstreamInstance, route: RouteRecord, request: ProxyRequest, upstreamPath: string): Promise<Omit<ProxyResponse, 'attempts' | 'durationMs'>> {
    const context = getContext();
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), route.timeoutMs);
    const startedAt = Date.now();

    const headers: Record<string, string> = {};
    for (const [key, value] of Object.entries(request.headers)) {
      const lower = key.toLowerCase();
      if (this.config.hopByHopHeaders.includes(lower)) continue;
      if (this.config.blockedRequestHeaders.includes(lower)) continue;
      if (value === undefined) continue;
      headers[lower] = Array.isArray(value) ? value.join(', ') : value;
    }

    headers['x-forwarded-for'] = request.clientIp ?? 'unknown';
    headers['x-forwarded-proto'] = 'http';
    headers['x-gateway-route'] = route.name;
    headers['x-gateway-service'] = route.targetService;
    if (context) {
      headers['x-request-id'] = context.requestId;
      headers['x-correlation-id'] = context.correlationId;
      if (context.traceId) headers['traceparent'] = buildTraceparent(context.traceId, context.spanId);
    }
    headers['x-orbit-upstream-instance'] = target.instanceId;

    this.inFlight.set(target.id, (this.inFlight.get(target.id) ?? 0) + 1);

    try {
      const response = await fetch(`${target.baseUrl.replace(/\/$/, '')}${upstreamPath}`, {
        method: request.method,
        headers,
        body: request.body && request.body.length > 0 && request.method.toUpperCase() !== 'GET' && request.method.toUpperCase() !== 'HEAD' ? new Uint8Array(request.body) : undefined,
        signal: controller.signal,
        redirect: 'manual',
      });

      const body = Buffer.from(await response.arrayBuffer());
      const responseHeaders: Record<string, string> = {};
      response.headers.forEach((value, key) => {
        if (this.config.hopByHopHeaders.includes(key.toLowerCase())) return;
        responseHeaders[key] = value;
      });

      if (response.status >= 500) {
        throw new UpstreamError(`Upstream returned HTTP ${response.status}`, {
          service: route.targetService,
          instance: target.instanceId,
          status: response.status,
        });
      }

      this.config.logger.info(
        {
          event: 'gateway.upstream.response',
          service: route.targetService,
          instance: target.instanceId,
          route: route.name,
          status: response.status,
          duration_ms: Date.now() - startedAt,
        },
        'upstream response',
      );

      return { status: response.status, headers: responseHeaders, body, upstream: { service: route.targetService, instanceId: target.instanceId } };
    } catch (error) {
      if (controller.signal.aborted) {
        throw new TimeoutError(`Upstream "${route.targetService}" timed out after ${route.timeoutMs}ms`, {
          service: route.targetService,
          instance: target.instanceId,
          timeoutMs: route.timeoutMs,
        });
      }
      throw error;
    } finally {
      clearTimeout(timer);
      const current = this.inFlight.get(target.id) ?? 1;
      if (current <= 1) this.inFlight.delete(target.id);
      else this.inFlight.set(target.id, current - 1);
    }
  }
}

function errorReason(error: unknown): string {
  if (error instanceof Error) return error.message.slice(0, 200);
  return 'unknown error';
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/** Rebuilds a W3C traceparent for the outgoing hop. */
export function buildTraceparent(traceId: string, spanId?: string): string {
  const parent = spanId && /^[0-9a-f]{16}$/.test(spanId) ? spanId : '0000000000000000';
  return `00-${traceId}-${parent}-01`;
}

/**
 * Rate limiting middleware.
 *
 * Three layers, all token-bucket and all Redis-backed when Redis is healthy:
 *   - global   (protects the platform)
 *   - per-client (API key / authenticated identity)
 *   - per-route (a slow or expensive route can be capped independently)
 *
 * A per-identity in-process bucket additionally runs in front of Redis so a hot
 * key cannot turn into a Redis hotspot, and so a Redis outage degrades to fair
 * per-instance limiting instead of no limiting at all.
 */
import type { NextFunction, Request, Response } from 'express';
import { InMemoryRateLimiter, RateLimitError, type RateLimitDecision, type RedisRateLimiter } from '@orbit/core';
import type { Metrics } from '@orbit/core';
import type { Logger } from 'pino';
import type { RouteRecord } from './domain.js';

export interface RateLimitConfig {
  globalRps: number;
  globalBurst: number;
  clientRps: number;
  clientBurst: number;
}

export interface RateLimitDeps {
  redisLimiter: RedisRateLimiter;
  config: RateLimitConfig;
  logger: Logger;
  metrics: Metrics;
  /** Redis health probe so the fallback state can be reported honestly. */
  isRedisHealthy: () => boolean;
}

export interface RateLimitSubject {
  /** Stable identity key: API key id, user id, or IP address. */
  key: string;
  rps: number;
  burst: number;
  scope: 'client' | 'anonymous';
}

/** Applies a decision to the response headers (X-RateLimit-*). */
export function applyRateLimitHeaders(res: Response, decision: RateLimitDecision): void {
  res.setHeader('x-ratelimit-limit', String(decision.limit));
  res.setHeader('x-ratelimit-remaining', String(decision.remaining));
  res.setHeader('x-ratelimit-reset', String(Math.ceil(decision.resetAtMs / 1000)));
}

export function createRateLimiter(deps: RateLimitDeps) {
  // Local guard per subject; keeps a single instance from hammering Redis and
  // provides the degraded path when Redis is down.
  const localBuckets = new Map<string, InMemoryRateLimiter>();
  const localFor = (subject: RateLimitSubject): InMemoryRateLimiter => {
    let limiter = localBuckets.get(subject.key);
    if (!limiter) {
      limiter = new InMemoryRateLimiter({ ratePerSecond: subject.rps, burst: subject.burst }, { maxKeys: 5_000 });
      localBuckets.set(subject.key, limiter);
      if (localBuckets.size > 20_000) {
        // Bound memory under a key-space flood: drop the oldest entries.
        const excess = localBuckets.size - 10_000;
        let dropped = 0;
        for (const key of localBuckets.keys()) {
          localBuckets.delete(key);
          dropped += 1;
          if (dropped >= excess) break;
        }
      }
    }
    return limiter;
  };

  return async (req: Request, res: Response, next: NextFunction): Promise<void> => {
    try {
      const route = (req as Request & { matchedRoute?: RouteRecord }).matchedRoute;
      // The limiter runs before the data-plane router resolves the route, so
      // `matchedRoute` is normally undefined here. Attribute the rejection to the
      // path the client actually called rather than the constant 'unmatched':
      // otherwise every 429 lands in a single bucket and the dashboard cannot show
      // *which* route is being throttled.
      const routeLabel = route?.name ?? labelForPath(req.path);
      const serviceLabel = route?.targetService ?? 'none';

      // Records a rejection against the same metric the proxy uses, so
      // `gateway_requests_total{status="429"}` reflects reality.
      const recordRejection = (): void => {
        deps.metrics.gatewayRequestsTotal.inc({
          method: req.method,
          route: routeLabel,
          status: '429',
          service: serviceLabel,
        });
      };

      // 1) global bucket — dimension is a constant, so it is a true global cap.
      const globalDecision = await deps.redisLimiter.consume('global', 1);
      if (!globalDecision.allowed) {
        recordRejection();
        throw new RateLimitError('Global rate limit exceeded', globalDecision.retryAfterMs / 1000);
      }

      // 2) per-identity bucket
      const principal = req.principal;
      const clientKey = principal ? `client:${principal.apiKeyId ?? principal.id}` : `ip:${req.ip ?? 'unknown'}`;
      const clientRps = principal ? deps.config.clientRps : Math.max(1, Math.floor(deps.config.clientRps / 4));
      const clientBurst = principal ? deps.config.clientBurst : Math.max(1, Math.floor(deps.config.clientBurst / 4));

      const local = localFor({ key: clientKey, rps: clientRps, burst: clientBurst, scope: principal ? 'client' : 'anonymous' });
      const localDecision = local.consume(clientKey, 1);
      if (!localDecision.allowed) {
        recordRejection();
        throw new RateLimitError('Client rate limit exceeded', localDecision.retryAfterMs / 1000);
      }

      if (deps.isRedisHealthy()) {
        const distributed = await deps.redisLimiter.consume(clientKey, 1);
        // The health flag is polled on an interval, so it can still say "healthy"
        // for a few seconds after Redis stops answering. The limiter knows the
        // truth: it falls back internally when the command times out, and that
        // degradation must be advertised on this response, not the next one.
        if (deps.redisLimiter.isDegraded()) {
          res.setHeader('x-ratelimit-mode', 'local-fallback');
          applyRateLimitHeaders(res, localDecision);
        } else {
          applyRateLimitHeaders(res, distributed);
        }
        if (!distributed.allowed) {
          recordRejection();
          throw new RateLimitError('Client rate limit exceeded', distributed.retryAfterMs / 1000);
        }
      } else {
        // Degraded mode: local buckets still enforce, but the advertised limit
        // is per-instance and the response says so.
        res.setHeader('x-ratelimit-mode', 'local-fallback');
        applyRateLimitHeaders(res, localDecision);
      }

      // 3) per-route bucket
      if (route?.rateLimit && deps.isRedisHealthy() && !deps.redisLimiter.isDegraded()) {
        const routeKey = `route:${route.name}:${clientKey}`;
        const routeDecision = await deps.redisLimiter.consume(routeKey, 1);
        if (!routeDecision.allowed) {
          recordRejection();
          throw new RateLimitError(`Rate limit exceeded for route "${route.name}"`, routeDecision.retryAfterMs / 1000);
        }
      }

      next();
    } catch (error) {
      next(error);
    }
  };
}

/**
 * Derives a bounded route label from a request path.
 *
 * The label must stay low-cardinality: ids and other variable segments are
 * replaced with `:param`, mirroring the templates the control-plane router uses.
 * This keeps `gateway_requests_total` to a handful of series per path shape while
 * still telling an operator which endpoint is being throttled.
 */
export function labelForPath(path: string | undefined): string {
  // A missing path must not throw: the limiter is on the critical path, and an
  // exception here would turn a rate-limit rejection into a 500.
  if (!path || typeof path !== 'string') return 'unknown';
  const normalised = path.replace(/\/+$/, '') || '/';
  const segments = normalised.split('/').filter(Boolean);
  const templated = segments.map((segment) => {
    // A segment that is numeric, a UUID, or a long opaque token is a parameter.
    if (/^\d+$/.test(segment)) return ':id';
    if (/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(segment)) return ':id';
    if (segment.length > 24) return ':id';
    return segment;
  });
  return `/${templated.join('/')}`;
}

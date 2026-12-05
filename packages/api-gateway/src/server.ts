/**
 * API Gateway — process entrypoint.
 *
 * Stateless by design: all mutable state lives in PostgreSQL/Redis, so any
 * number of gateway instances can run behind a load balancer.
 */
import http from 'node:http';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { randomUUID } from 'node:crypto';
import { z } from 'zod';
import express from 'express';
import helmet from 'helmet';
import cors from 'cors';
import {
  CircuitBreakerRegistry,
  Database,
  HealthRegistry,
  Lifecycle,
  LoadBalancer,
  Metrics,
  RedisRateLimiter,
  ServiceAuthenticator,
  baseEnvSchema,
  captureRawBody,
  closeRedis,
  connectRedis,
  createLogger,
  createRedisClient,
  errorHandler,
  loadConfig,
  notFoundHandler,
  parseCorsOrigins,
  redisHealth,
  requestContextMiddleware,
  resolveDatabaseUrl,
  runMigrations,
  sendSuccess,
  type BaseEnv,
} from '@orbit/core';
import type { Request, Response } from 'express';
import { GatewayRepository } from './repository.js';
import { authenticate, requireAuth, requirePermission, type AuthConfig } from './auth.js';
import { DiscoveryClient } from './discovery-client.js';
import { ProxyEngine } from './proxy.js';
import { createRateLimiter } from './rate-limit.js';
import { idempotencyMiddleware } from './idempotency.js';
import { RouteCache, createDataPlaneRouter, createGatewayControlRouter } from './routes.js';

const envSchema = baseEnvSchema.extend({
  GATEWAY_DISCOVERY_CACHE_MS: z.coerce.number().int().min(100).default(2_000),
  GATEWAY_DISCOVERY_STALE_MS: z.coerce.number().int().min(1000).default(30_000),
  GATEWAY_UPSTREAM_TIMEOUT_MS: z.coerce.number().int().min(100).default(10_000),
  GATEWAY_ROUTE_CACHE_MS: z.coerce.number().int().min(100).default(2_000),
  GATEWAY_IDEMPOTENCY_LOCK_SECONDS: z.coerce.number().int().min(5).default(30),
  GATEWAY_BREAKER_FAILURE_THRESHOLD: z.coerce.number().int().min(1).default(5),
  GATEWAY_BREAKER_RECOVERY_MS: z.coerce.number().int().min(100).default(10_000),
  GATEWAY_BREAKER_WINDOW_MS: z.coerce.number().int().min(100).default(10_000),
  GATEWAY_BREAKER_SUCCESS_THRESHOLD: z.coerce.number().int().min(1).default(2),
  GATEWAY_CORS_ORIGINS: z.string().optional(),
  GATEWAY_ALLOW_ANONYMOUS_SERVICE_CALLS: z.coerce.boolean().default(false),
  MIGRATIONS_DIR: z.string().optional(),
});

type GatewayEnv = BaseEnv & z.infer<typeof envSchema>;

const HOP_BY_HOP = [
  'connection',
  'keep-alive',
  'proxy-authenticate',
  'proxy-authorization',
  'te',
  'trailer',
  'transfer-encoding',
  'upgrade',
  'host',
  'content-length',
];

// Headers the gateway strips before forwarding: upstream services must receive
// the gateway's verified identity, never the caller's raw credentials.
const BLOCKED_REQUEST_HEADERS = ['x-service-auth', 'x-api-key', 'authorization', 'cookie'];

async function main(): Promise<void> {
  const env = loadConfig(envSchema) as GatewayEnv;
  const instanceId = env.INSTANCE_ID ?? randomUUID();
  const logger = createLogger({ serviceName: env.SERVICE_NAME, instanceId, level: env.LOG_LEVEL, pretty: env.NODE_ENV === 'development' });

  const metrics = new Metrics({ serviceName: env.SERVICE_NAME, instanceId });
  const database = new Database(
    {
      connectionString: resolveDatabaseUrl(env),
      max: env.DATABASE_POOL_MAX,
      statementTimeoutMs: env.DATABASE_STATEMENT_TIMEOUT_MS,
      applicationName: 'orbit-api-gateway',
    },
    logger,
  );

  const redis = createRedisClient({ url: env.REDIS_URL }, logger, 'gateway-ratelimit');
  let redisHealthy = false;
  await connectRedis(redis)
    .then(() => {
      redisHealthy = true;
    })
    .catch((error: unknown) => {
      logger.warn({ event: 'redis.unavailable', err: error }, 'Redis unavailable; rate limiting will run in local fallback mode');
    });

  const migrationsDir = env.MIGRATIONS_DIR ?? path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..', 'migrations');
  const migrations = await runMigrations(database, migrationsDir);
  logger.info({ event: 'gateway.migrations', ...migrations }, 'schema ready');

  const repository = new GatewayRepository(database);
  const routeCache = new RouteCache(repository, env.GATEWAY_ROUTE_CACHE_MS);

  const breakers = new CircuitBreakerRegistry(
    {
      failureThreshold: env.GATEWAY_BREAKER_FAILURE_THRESHOLD,
      failureWindowMs: env.GATEWAY_BREAKER_WINDOW_MS,
      recoveryTimeoutMs: env.GATEWAY_BREAKER_RECOVERY_MS,
      successThreshold: env.GATEWAY_BREAKER_SUCCESS_THRESHOLD,
      halfOpenMaxCalls: 1,
    },
    {},
  );

  const serviceAuthenticator = new ServiceAuthenticator({ secret: env.SERVICE_AUTH_SECRET, maxSkewSeconds: env.SERVICE_AUTH_MAX_SKEW_SECONDS });

  const authConfig: AuthConfig = {
    jwt: {
      secret: env.JWT_SECRET,
      issuer: env.JWT_ISSUER,
      audience: env.JWT_AUDIENCE,
      accessTtlSeconds: env.ACCESS_TOKEN_TTL_SECONDS,
      refreshTtlSeconds: env.REFRESH_TOKEN_TTL_SECONDS,
    },
    serviceAuthSecret: env.SERVICE_AUTH_SECRET,
    allowAnonymousReads: false,
  };

  const discovery = new DiscoveryClient({
    registryUrl: env.REGISTRY_URL,
    cacheTtlMs: env.GATEWAY_DISCOVERY_CACHE_MS,
    staleTtlMs: env.GATEWAY_DISCOVERY_STALE_MS,
    requestTimeoutMs: env.GATEWAY_UPSTREAM_TIMEOUT_MS,
    serviceAuthHeader: () => serviceAuthenticator.signRequest('api-gateway', { method: 'GET', path: '/api/v1/registry/services' }),
    logger,
    breakers,
  });

  const proxy = new ProxyEngine({
    discovery,
    loadBalancer: new LoadBalancer(),
    breakers,
    metrics,
    logger,
    hopByHopHeaders: HOP_BY_HOP,
    blockedRequestHeaders: BLOCKED_REQUEST_HEADERS,
  });

  const redisLimiter = new RedisRateLimiter(redis as never, {
    ratePerSecond: env.RATE_LIMIT_GLOBAL_RPS,
    burst: env.RATE_LIMIT_BURST,
  }, { prefix: 'orbit:ratelimit' });
  const clientLimiter = new RedisRateLimiter(redis as never, {
    ratePerSecond: env.RATE_LIMIT_CLIENT_RPS,
    burst: env.RATE_LIMIT_BURST,
  }, { prefix: 'orbit:ratelimit:client' });

  void clientLimiter;

  const rateLimiter = createRateLimiter({
    redisLimiter,
    config: {
      globalRps: env.RATE_LIMIT_GLOBAL_RPS,
      globalBurst: env.RATE_LIMIT_BURST,
      clientRps: env.RATE_LIMIT_CLIENT_RPS,
      clientBurst: env.RATE_LIMIT_BURST,
    },
    logger,
    metrics,
    isRedisHealthy: () => redisHealthy,
  });

  const app = express();
  app.disable('x-powered-by');
  app.set('trust proxy', 1);
  app.use(helmet({ crossOriginResourcePolicy: { policy: 'same-site' } }));
  const corsOrigins = parseCorsOrigins(env.GATEWAY_CORS_ORIGINS ?? env.CORS_ORIGINS);
  app.use(cors({ origin: corsOrigins === '*' ? '*' : corsOrigins, methods: ['GET', 'POST', 'PUT', 'PATCH', 'DELETE', 'OPTIONS'], maxAge: 600 }));
  app.use(express.json({ limit: env.REQUEST_BODY_LIMIT, verify: captureRawBody }));
  app.use(
    requestContextMiddleware({
      serviceName: env.SERVICE_NAME,
      instanceId,
      logger,
      observe: (info) => {
        metrics.httpRequestsTotal.inc({ service: env.SERVICE_NAME, method: info.method, route: info.route, status: String(info.status) });
        metrics.httpRequestDuration.observe({ service: env.SERVICE_NAME, method: info.method, route: info.route, status: String(info.status) }, info.durationMs / 1000);
      },
    }),
  );

  const health = new HealthRegistry('api-gateway');
  health.register({
    name: 'postgresql',
    critical: true,
    check: async () => {
      const result = await database.healthCheck();
      return { status: result.ok ? 'UP' : 'DOWN', latencyMs: result.latencyMs };
    },
  });
  health.register({
    name: 'redis',
    critical: false,
    check: async () => {
      const result = await redisHealth(redis);
      redisHealthy = result.ok;
      return { status: result.ok ? 'UP' : 'DEGRADED', latencyMs: result.latencyMs };
    },
  });

  app.get('/health', (_req: Request, res: Response) => {
    sendSuccess(res, health.liveness());
  });
  app.get('/ready', async (_req: Request, res: Response) => {
    const report = await health.readiness();
    res.status(report.ready ? 200 : 503).json({ data: report });
  });
  app.get('/metrics', async (_req: Request, res: Response) => {
    for (const [target, snapshot] of Object.entries(breakers.snapshots())) {
      metrics.observeCircuitState(target, snapshot.state);
    }
    res.setHeader('content-type', metrics.contentType());
    res.send(await metrics.render());
  });

  // Data plane authentication runs before rate limiting so that the limiter can
  // key on a verified identity rather than an unauthenticated header.
  app.use('/api/v1', authenticate({ repository, config: authConfig, serviceAuthenticator }));
  app.use('/api/v1', idempotencyMiddleware({ repository, lockSeconds: env.GATEWAY_IDEMPOTENCY_LOCK_SECONDS }));
  app.use('/api/v1', rateLimiter);

  const deps = {
    repository,
    proxy,
    discovery,
    authConfig,
    metrics,
    logger,
    requirePermission,
    requireAuth,
    cache: routeCache,
    breakers,
    serviceAuthHeader: () => serviceAuthenticator.signRequest('api-gateway', { method: 'GET', path: '/api/v1/operations/stats' }),
  };

  app.use('/api/v1', createGatewayControlRouter(deps));

  // Data plane: everything else under /api/v1 that matches a registered route.
  app.use('/api/v1', createDataPlaneRouter({ repository, proxy, routeCache, requireAuth }));

  app.use(notFoundHandler());
  app.use(errorHandler(logger));

  const server = http.createServer(app);
  const lifecycle = new Lifecycle(logger, env.SHUTDOWN_GRACE_MS);
  lifecycle.trackServer(server);
  lifecycle.register({ name: 'redis', run: async () => closeRedis(redis) });
  lifecycle.register({ name: 'postgresql', run: async () => database.close() });
  lifecycle.installSignalHandlers();

  await new Promise<void>((resolve) => {
    server.listen(env.GATEWAY_PORT, '0.0.0.0', () => {
      logger.info({ event: 'gateway.listening', port: env.GATEWAY_PORT, instance_id: instanceId }, 'api gateway listening');
      resolve();
    });
  });

  // Keep the Redis health flag fresh even when /ready is never polled.
  setInterval(() => {
    void redisHealth(redis).then((result) => {
      redisHealthy = result.ok;
    });
  }, 5_000).unref();
}

main().catch((error: unknown) => {
  console.error('api-gateway failed to start', error);
  process.exit(1);
});



/**
 * Service Registry — process entrypoint.
 */
import http from 'node:http';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { randomUUID } from 'node:crypto';
import { z } from 'zod';
import express from 'express';
import helmet from 'helmet';
import {
  AuthenticationError,
  Database,
  HealthRegistry,
  Lifecycle,
  Metrics,
  ServiceAuthenticator,
  baseEnvSchema,
  canonicalBody,
  captureRawBody,
  closeRedis,
  connectRedis,
  createLogger,
  createRedisClient,
  errorHandler,
  loadConfig,
  notFoundHandler,
  requestContextMiddleware,
  resolveDatabaseUrl,
  runMigrations,
  sendSuccess,
  type BaseEnv,
} from '@orbit/core';
import type { Request } from 'express';
import { RegistryRepository } from './repository.js';
import { HealthProber } from './health-prober.js';
import { RedisDiscoveryCache, RegistryService } from './service.js';
import { createRegistryRouter } from './routes.js';

const envSchema = baseEnvSchema.extend({
  REGISTRY_HEALTH_INTERVAL_MS: z.coerce.number().int().min(1000).default(10_000),
  REGISTRY_PROBE_TIMEOUT_MS: z.coerce.number().int().min(100).default(2_000),
  REGISTRY_PROBE_CONCURRENCY: z.coerce.number().int().min(1).max(64).default(8),
  REGISTRY_INSTANCE_TTL_SECONDS: z.coerce.number().int().min(5).default(45),
  REGISTRY_DISCOVERY_CACHE_TTL_SECONDS: z.coerce.number().int().min(1).default(5),
  MIGRATIONS_DIR: z.string().optional(),
});

type RegistryEnv = BaseEnv & z.infer<typeof envSchema>;

async function main(): Promise<void> {
  const env = loadConfig(envSchema) as RegistryEnv;
  const instanceId = env.INSTANCE_ID ?? randomUUID();
  const logger = createLogger({ serviceName: env.SERVICE_NAME, instanceId, level: env.LOG_LEVEL, pretty: env.NODE_ENV === 'development' });

  const metrics = new Metrics({ serviceName: env.SERVICE_NAME, instanceId });
  const database = new Database(
    {
      connectionString: resolveDatabaseUrl(env),
      max: env.DATABASE_POOL_MAX,
      statementTimeoutMs: env.DATABASE_STATEMENT_TIMEOUT_MS,
      applicationName: 'orbit-service-registry',
    },
    logger,
  );

  const redis = createRedisClient({ url: env.REDIS_URL }, logger, 'registry-cache');
  await connectRedis(redis).catch((error: unknown) => {
    logger.warn({ event: 'redis.unavailable', err: error }, 'Redis unavailable; discovery cache disabled');
  });

  const migrationsDir = env.MIGRATIONS_DIR ?? path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..', 'migrations');
  const migrationResult = await runMigrations(database, migrationsDir);
  logger.info({ event: 'registry.migrations', ...migrationResult }, 'schema ready');

  const repository = new RegistryRepository(database);
  const cache = new RedisDiscoveryCache(redis as unknown as ConstructorParameters<typeof RedisDiscoveryCache>[0], {
    ttlSeconds: env.REGISTRY_DISCOVERY_CACHE_TTL_SECONDS,
  });
  const registryService = new RegistryService(repository, logger, {
    cache,
    defaultTtlSeconds: env.REGISTRY_INSTANCE_TTL_SECONDS,
  });

  const prober = new HealthProber(repository, logger, {
    lockBackend: redis,
    metrics,
    probe: { timeoutMs: env.REGISTRY_PROBE_TIMEOUT_MS, concurrency: env.REGISTRY_PROBE_CONCURRENCY },
  });

  const authenticator = new ServiceAuthenticator({ secret: env.SERVICE_AUTH_SECRET, maxSkewSeconds: env.SERVICE_AUTH_MAX_SKEW_SECONDS });

  /**
   * Write access requires either a verified internal service identity or an
   * operator token. External headers alone are never sufficient.
   */
  const requireWriteAccess = (req: Request): void => {
    const header = req.header('x-service-auth');
    const authorization = req.header('authorization');
    if (header) {
      authenticator.verifyRequest(header, { method: req.method, path: req.originalUrl.split('?')[0] ?? req.path, body: canonicalBody(req) });
      return;
    }
    if (authorization?.toLowerCase().startsWith('bearer ')) {
      const token = authorization.slice(7).trim();
      if (token.length > 0 && token === env.SERVICE_AUTH_SECRET) return;
    }
    throw new AuthenticationError('Registry write operations require a verified service identity', 'SERVICE_AUTH_REQUIRED');
  };

  const app = express();
  app.disable('x-powered-by');
  app.set('trust proxy', 1);
  app.use(helmet());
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

  const health = new HealthRegistry('service-registry');
  health.register({ name: 'postgresql', critical: true, check: async () => {
    const result = await database.healthCheck();
    return { status: result.ok ? 'UP' : 'DOWN', latencyMs: result.latencyMs };
  } });
  health.register({ name: 'redis', critical: false, check: async () => {
    const startedAt = Date.now();
    const ok = redis.status === 'ready';
    return { status: ok ? 'UP' : 'DEGRADED', latencyMs: Date.now() - startedAt };
  } });

  app.get('/health', (_req, res) => {
    sendSuccess(res, health.liveness());
  });
  app.get('/ready', async (_req, res) => {
    const report = await health.readiness();
    res.status(report.ready ? 200 : 503).json({ data: report });
  });
  app.get('/metrics', async (_req, res) => {
    res.setHeader('content-type', metrics.contentType());
    res.send(await metrics.render());
  });

  app.use('/api/v1', createRegistryRouter({ service: registryService, prober, requireWriteAccess }));
  app.use(notFoundHandler());
  app.use(errorHandler(logger));

  const server = http.createServer(app);
  const lifecycle = new Lifecycle(logger, env.SHUTDOWN_GRACE_MS);
  lifecycle.trackServer(server);
  lifecycle.register({ name: 'health-prober', run: async () => prober.stop() });
  lifecycle.register({ name: 'redis', run: async () => closeRedis(redis) });
  lifecycle.register({ name: 'postgresql', run: async () => database.close() });
  lifecycle.installSignalHandlers();

  prober.start(env.REGISTRY_HEALTH_INTERVAL_MS);

  await new Promise<void>((resolve) => {
    server.listen(env.REGISTRY_PORT, '0.0.0.0', () => {
      logger.info({ event: 'registry.listening', port: env.REGISTRY_PORT, instance_id: instanceId }, 'service registry listening');
      resolve();
    });
  });
}


main().catch((error: unknown) => {
  // Bootstrap failures must be visible even though the logger is not built yet.
  console.error('service-registry failed to start', error);
  process.exit(1);
});

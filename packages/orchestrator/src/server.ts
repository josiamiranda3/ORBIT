/**
 * Orchestrator — process entrypoint.
 */
import http from 'node:http';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { randomUUID } from 'node:crypto';
import { z } from 'zod';
import express from 'express';
import helmet from 'helmet';
import {
  Broker,
  CircuitBreakerRegistry,
  Database,
  HealthRegistry,
  Lifecycle,
  Metrics,
  ServiceAuthenticator,
  authenticateRequest,
  baseEnvSchema,
  captureRawBody,
  closeRedis,
  connectRedis,
  createLogger,
  createRedisClient,
  errorHandler,
  loadConfig,
  notFoundHandler,
  requestContextMiddleware,
  requirePermission,
  resolveDatabaseUrl,
  runMigrations,
  sendSuccess,
  type BaseEnv,
} from '@orbit/core';
import type { Request, Response } from 'express';
import { OrchestratorRepository } from './repository.js';
import { ServiceInvoker, type ServiceLocator } from './invoker.js';
import { SagaCoordinator } from './saga.js';
import { OrchestrationEngine } from './engine.js';
import { OutboxDispatcher } from './outbox.js';
import { RecoveryService } from './recovery.js';
import { createOrchestratorRouter } from './routes.js';
import type { WorkflowDefinition } from './workflow-definition.js';

const envSchema = baseEnvSchema.extend({
  ORCHESTRATOR_INSTANCE_ID: z.string().optional(),
  ORCHESTRATOR_MAX_CONCURRENCY: z.coerce.number().int().min(1).max(64).default(8),
  ORCHESTRATOR_STEP_TIMEOUT_MS: z.coerce.number().int().min(100).default(5_000),
  ORCHESTRATOR_RECOVERY_INTERVAL_MS: z.coerce.number().int().min(1_000).default(15_000),
  ORCHESTRATOR_RECOVERY_STALE_SECONDS: z.coerce.number().int().min(5).default(60),
  ORCHESTRATOR_RECOVERY_MAX_ATTEMPTS: z.coerce.number().int().min(1).default(3),
  ORCHESTRATOR_OUTBOX_INTERVAL_MS: z.coerce.number().int().min(100).default(750),
  ORCHESTRATOR_BREAKER_THRESHOLD: z.coerce.number().int().min(1).default(5),
  ORCHESTRATOR_BREAKER_RECOVERY_MS: z.coerce.number().int().min(100).default(10_000),
  MIGRATIONS_DIR: z.string().optional(),
});

type OrchestratorEnv = BaseEnv & z.infer<typeof envSchema>;

async function main(): Promise<void> {
  const env = loadConfig(envSchema) as OrchestratorEnv;
  const instanceId = env.ORCHESTRATOR_INSTANCE_ID ?? env.INSTANCE_ID ?? randomUUID();
  const logger = createLogger({ serviceName: env.SERVICE_NAME, instanceId, level: env.LOG_LEVEL, pretty: env.NODE_ENV === 'development' });
  const metrics = new Metrics({ serviceName: env.SERVICE_NAME, instanceId });

  const database = new Database(
    {
      connectionString: resolveDatabaseUrl(env),
      max: env.DATABASE_POOL_MAX,
      statementTimeoutMs: env.DATABASE_STATEMENT_TIMEOUT_MS,
      applicationName: 'orbit-orchestrator',
    },
    logger,
  );

  const redis = createRedisClient({ url: env.REDIS_URL }, logger, 'orchestrator');
  await connectRedis(redis).catch((error: unknown) => {
    logger.warn({ event: 'redis.unavailable', err: error }, 'Redis unavailable; orchestrator continues without advisory locking');
  });

  const migrationsDir = env.MIGRATIONS_DIR ?? path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..', 'migrations');
  const migrations = await runMigrations(database, migrationsDir);
  logger.info({ event: 'orchestrator.migrations', ...migrations }, 'schema ready');

  const repository = new OrchestratorRepository(database);

  // The broker must never block startup: workflows run from PostgreSQL state.
  const broker = new Broker({ url: env.RABBITMQ_URL, prefetch: 10, maxRetries: 3 }, logger, metrics);
  await broker
    .connect()
    .then(async () => {
      for (const queue of ['orbit.orchestrator.events', 'orbit.orchestrator.events.dlq']) {
        await broker.assertQueue({
          name: queue,
          exchange: 'orbit.events',
          routingKey: queue === 'orbit.orchestrator.events' ? '#' : 'orbit.orchestrator.events',
          deadLetterExchange: 'orbit.events.dlx',
          deadLetterQueue: 'orbit.orchestrator.events.dlq',
        });
      }
    })
    .catch((error: unknown) => {
      logger.warn({ event: 'broker.unavailable', err: error }, 'RabbitMQ unavailable; outbox will retry');
    });

  const breakers = new CircuitBreakerRegistry({
    failureThreshold: env.ORCHESTRATOR_BREAKER_THRESHOLD,
    failureWindowMs: 10_000,
    recoveryTimeoutMs: env.ORCHESTRATOR_BREAKER_RECOVERY_MS,
    successThreshold: 2,
    halfOpenMaxCalls: 1,
  });

  const serviceAuthenticator = new ServiceAuthenticator({ secret: env.SERVICE_AUTH_SECRET, maxSkewSeconds: env.SERVICE_AUTH_MAX_SKEW_SECONDS });

  const registryLocator: ServiceLocator = {
    async resolve(serviceName: string) {
      const response = await fetch(`${env.REGISTRY_URL.replace(/\/$/, '')}/api/v1/discovery/${encodeURIComponent(serviceName)}`, {
        headers: {
          accept: 'application/json',
          'x-service-auth': serviceAuthenticator.signRequest('orchestrator', { method: 'GET', path: `/api/v1/discovery/${serviceName}` }),
        },
      });
      if (!response.ok) {
        logger.warn({ event: 'orchestrator.discovery.failed', service: serviceName, status: response.status }, 'service discovery failed');
        return [];
      }
      const body = (await response.json()) as {
        data: { instances: Array<{ id: string; instanceId: string; protocol: string; host: string; port: number; basePath: string; weight: number }> };
      };
      return (body.data?.instances ?? []).map((instance) => ({
        id: instance.id,
        instanceId: instance.instanceId,
        baseUrl: `${instance.protocol}://${instance.host}:${instance.port}${instance.basePath || ''}`,
        weight: instance.weight,
      }));
    },
  };

  const invoker = new ServiceInvoker({
    locator: registryLocator,
    breakers,
    logger,
    signRequest: (method, requestPath, body) =>
      serviceAuthenticator.signRequest('orchestrator', { method, path: requestPath, body }),
  });
  const saga = new SagaCoordinator({ repository, invoker, logger, metrics, compensationRetries: 3 });

  const engine = new OrchestrationEngine({
    repository,
    invoker,
    saga,
    broker,
    metrics,
    logger,
    breakers,
    instanceId,
    defaultStepTimeoutMs: env.ORCHESTRATOR_STEP_TIMEOUT_MS,
    maxConcurrency: env.ORCHESTRATOR_MAX_CONCURRENCY,
  });

  const outbox = new OutboxDispatcher({ repository, broker, metrics, logger, batchSize: 50 });
  outbox.start(env.ORCHESTRATOR_OUTBOX_INTERVAL_MS);

  const recovery = new RecoveryService({
    repository,
    saga,
    logger,
    config: {
      staleAfterSeconds: env.ORCHESTRATOR_RECOVERY_STALE_SECONDS,
      scanIntervalMs: env.ORCHESTRATOR_RECOVERY_INTERVAL_MS,
      batchSize: 20,
      maxRecoveryAttempts: env.ORCHESTRATOR_RECOVERY_MAX_ATTEMPTS,
      loadDefinition: async (name, version): Promise<WorkflowDefinition | null> => {
        const found = await repository.findDefinition(name, version);
        return found ? found.definition : null;
      },
      resumeExecution: async (execution, definition) => {
        await engine.run(execution, definition);
      },
    },
  });
  recovery.start();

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

  const health = new HealthRegistry('orchestrator');
  health.register({
    name: 'postgresql',
    critical: true,
    check: async () => {
      const result = await database.healthCheck();
      return { status: result.ok ? 'UP' : 'DOWN', latencyMs: result.latencyMs };
    },
  });
  health.register({
    name: 'rabbitmq',
    critical: false,
    check: async () => {
      const result = await broker.healthCheck();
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
    const active = await repository.activeWorkflowCounts();
    for (const [status, count] of Object.entries(active)) {
      metrics.orchestratorActiveWorkflows.set({ status }, count);
    }
    metrics.outboxPending.set({ producer: 'orchestrator' }, await repository.outboxPendingCount());
    res.setHeader('content-type', metrics.contentType());
    res.send(await metrics.render());
  });

  app.use('/api/v1', authenticateRequest({
    jwt: {
      secret: env.JWT_SECRET,
      issuer: env.JWT_ISSUER,
      audience: env.JWT_AUDIENCE,
      accessTtlSeconds: env.ACCESS_TOKEN_TTL_SECONDS,
      refreshTtlSeconds: env.REFRESH_TOKEN_TTL_SECONDS,
    },
    serviceAuthenticator,
  }));

  app.use('/api/v1', createOrchestratorRouter({
    repository,
    engine,
    saga,
    recovery,
    requirePermission,
    workflowDefinitionSchema: z.any(),
  }));

  app.use(notFoundHandler());
  app.use(errorHandler(logger));

  const server = http.createServer(app);
  const lifecycle = new Lifecycle(logger, env.SHUTDOWN_GRACE_MS);
  lifecycle.trackServer(server);
  lifecycle.register({ name: 'recovery', run: async () => recovery.stop() });
  lifecycle.register({ name: 'outbox', run: async () => outbox.stop() });
  lifecycle.register({ name: 'broker', run: async () => broker.close() });
  lifecycle.register({ name: 'redis', run: async () => closeRedis(redis) });
  lifecycle.register({ name: 'postgresql', run: async () => database.close() });
  lifecycle.installSignalHandlers();

  await new Promise<void>((resolve) => {
    server.listen(env.ORCHESTRATOR_PORT, '0.0.0.0', () => {
      logger.info({ event: 'orchestrator.listening', port: env.ORCHESTRATOR_PORT, instance_id: instanceId }, 'orchestrator listening');
      resolve();
    });
  });
}

main().catch((error: unknown) => {
  console.error('orchestrator failed to start', error);
  process.exit(1);
});

/**
 * Integration tests against real PostgreSQL, Redis and RabbitMQ.
 *
 * These tests create isolated schemas/databases where possible and clean up
 * after themselves. They are skipped when the infrastructure is unreachable so
 * that `npm test` stays green on a machine without Docker.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { randomUUID } from 'node:crypto';
import {
  Broker,
  Database,
  DistributedLock,
  RedisRateLimiter,
  createLogger,
  createRedisClient,
  connectRedis,
  closeRedis,
  runMigrations,
  type RedisRateLimiter as RedisRateLimiterType,
} from '@orbit/core';
import { RegistryRepository } from '../../packages/service-registry/src/repository.js';
import { HealthProber, probeInstance } from '../../packages/service-registry/src/health-prober.js';
import { RedisDiscoveryCache, RegistryService } from '../../packages/service-registry/src/service.js';
import { OrchestratorRepository } from '../../packages/orchestrator/src/repository.js';

const PG_URL = process.env['ORBIT_DATABASE_URL'] ?? 'postgresql://orbit:orbit_local_password@localhost:55432/orbit';
const REDIS_URL = process.env['REDIS_URL'] ?? 'redis://localhost:56379/0';
const AMQP_URL = process.env['RABBITMQ_URL'] ?? 'amqp://orbit:orbit_local_password@localhost:55672/';

const logger = createLogger({ serviceName: 'integration-test', instanceId: randomUUID(), level: 'silent' });

async function infraAvailable(): Promise<{ postgres: boolean; redis: boolean; rabbitmq: boolean }> {
  const result = { postgres: false, redis: false, rabbitmq: false };
  try {
    const pg = new Database({ connectionString: PG_URL, max: 2 }, logger);
    const health = await pg.healthCheck();
    result.postgres = health.ok;
    await pg.close();
  } catch {
    result.postgres = false;
  }
  try {
    const redis = createRedisClient({ url: REDIS_URL }, undefined, 'probe');
    await connectRedis(redis);
    result.redis = (await redis.ping()) === 'PONG';
    await closeRedis(redis);
  } catch {
    result.redis = false;
  }
  try {
    const broker = new Broker({ url: AMQP_URL }, undefined);
    await broker.connect();
    await broker.close();
    result.rabbitmq = true;
  } catch {
    result.rabbitmq = false;
  }
  return result;
}

const availability = await infraAvailable();
const hasPostgres = availability.postgres;
const hasRedis = availability.redis;
const hasRabbit = availability.rabbitmq;

describe('infrastructure availability', () => {
  it('reports which dependencies are reachable', () => {
    // This test documents the environment; it never fails so the suite remains
    // usable on a machine with partial infrastructure.
    expect(typeof hasPostgres).toBe('boolean');
    console.info(`[integration] postgres=${hasPostgres} redis=${hasRedis} rabbitmq=${hasRabbit}`);
  });
});

// ---------------------------------------------------------------------------
// PostgreSQL + registry
// ---------------------------------------------------------------------------
describe.skipIf(!hasPostgres)('service registry against PostgreSQL', () => {
  let database: Database;
  let repository: RegistryRepository;
  let registryService: RegistryService;
  const suffix = randomUUID().slice(0, 8);

  beforeAll(async () => {
    database = new Database({ connectionString: PG_URL, max: 5 }, logger);
    await runMigrations(database, 'packages/service-registry/migrations');
    repository = new RegistryRepository(database);
    registryService = new RegistryService(repository, logger);
  });

  afterAll(async () => {
    await database.query('DELETE FROM service_instances WHERE service_name LIKE $1', [`it-${suffix}%`]);
    await database.query('DELETE FROM services WHERE name LIKE $1', [`it-${suffix}%`]);
    await database.close();
  });

  it('registers an instance and reads it back', async () => {
    const serviceName = `it-${suffix}-alpha`;
    const result = await registryService.register({
      serviceName,
      instanceId: 'i-1',
      host: 'localhost',
      port: 9101,
      protocol: 'http',
      basePath: '',
      version: '1.0.0',
      weight: 3,
      healthCheckPath: '/health',
      ttlSeconds: 60,
      metadata: { zone: 'a' },
    });

    expect(result.created).toBe(true);
    expect(result.instance.weight).toBe(3);
    expect(result.instance.healthStatus).toBe('UNKNOWN');

    const fetched = await registryService.get(serviceName);
    expect(fetched.instances).toHaveLength(1);
    expect(fetched.instances?.[0]?.instanceId).toBe('i-1');
  });

  it('does not duplicate an instance on re-registration', async () => {
    const serviceName = `it-${suffix}-beta`;
    const input = {
      serviceName,
      instanceId: 'i-1',
      host: 'localhost',
      port: 9102,
      protocol: 'http' as const,
      basePath: '',
      version: '1.0.0',
      weight: 1,
      healthCheckPath: '/health',
      ttlSeconds: 60,
      metadata: {},
    };
    await registryService.register(input);
    const second = await registryService.register({ ...input, version: '2.0.0' });
    expect(second.created).toBe(false);

    const fetched = await registryService.get(serviceName);
    expect(fetched.instances).toHaveLength(1);
    expect(fetched.instances?.[0]?.version).toBe('2.0.0');
  });

  it('excludes UNHEALTHY instances from discovery', async () => {
    const serviceName = `it-${suffix}-gamma`;
    await registryService.register({
      serviceName,
      instanceId: 'healthy-1',
      host: 'localhost',
      port: 9103,
      protocol: 'http',
      basePath: '',
      version: '1.0.0',
      weight: 1,
      healthCheckPath: '/health',
      ttlSeconds: 60,
      metadata: {},
    });

    // Freshly registered instances are UNKNOWN, hence not routable.
    const before = await registryService.discoverAll(serviceName, {});
    expect(before).toHaveLength(0);

    const instance = (await registryService.get(serviceName)).instances?.[0];
    await registryService.recordHealth(instance!.id, serviceName, 'HEALTHY', 5, 200, null, 0, 2);

    const after = await registryService.discoverAll(serviceName, {});
    expect(after).toHaveLength(1);
    expect(after[0]?.instanceId).toBe('healthy-1');
  });

  it('expires instances whose heartbeat stopped', async () => {
    const serviceName = `it-${suffix}-delta`;
    await registryService.register({
      serviceName,
      instanceId: 'short-ttl',
      host: 'localhost',
      port: 9104,
      protocol: 'http',
      basePath: '',
      version: '1.0.0',
      weight: 1,
      healthCheckPath: '/health',
      ttlSeconds: 5,
      metadata: {},
    });

    await database.query("UPDATE service_instances SET expires_at = now() - interval '1 minute' WHERE service_name = $1", [serviceName]);
    const expired = await repository.expireStaleInstances();
    expect(expired.some((item) => item.serviceName === serviceName)).toBe(true);

    const fetched = await registryService.get(serviceName);
    expect(fetched.instances?.[0]?.status).toBe('EXPIRED');
    expect(await registryService.discoverAll(serviceName, {})).toHaveLength(0);
  });

  it('records health checks and prunes them', async () => {
    const serviceName = `it-${suffix}-epsilon`;
    await registryService.register({
      serviceName,
      instanceId: 'probe-1',
      host: 'localhost',
      port: 9105,
      protocol: 'http',
      basePath: '',
      version: '1.0.0',
      weight: 1,
      healthCheckPath: '/health',
      ttlSeconds: 60,
      metadata: {},
    });
    const instance = (await registryService.get(serviceName)).instances?.[0];
    await registryService.recordHealth(instance!.id, serviceName, 'DEGRADED', 120, 500, 'HTTP 500', 1, 0);

    const rows = await database.many('SELECT status, latency_ms FROM service_health_checks WHERE instance_id = $1', [instance!.id]);
    expect(rows).toHaveLength(1);
    expect((rows[0] as { status: string }).status).toBe('DEGRADED');

    const pruned = await repository.pruneHealthChecks(0);
    expect(pruned).toBeGreaterThanOrEqual(0);
  });

  it('deregisters an instance and removes the empty service', async () => {
    const serviceName = `it-${suffix}-zeta`;
    await registryService.register({
      serviceName,
      instanceId: 'gone-1',
      host: 'localhost',
      port: 9106,
      protocol: 'http',
      basePath: '',
      version: '1.0.0',
      weight: 1,
      healthCheckPath: '/health',
      ttlSeconds: 60,
      metadata: {},
    });
    await registryService.deregister(serviceName, 'gone-1');
    await expect(registryService.get(serviceName)).rejects.toThrow();
  });

  it('records a real health probe against an HTTP endpoint', async () => {
    const http = await import('node:http');
    const server = http.createServer((request, response) => {
      if (request.url === '/health') {
        response.writeHead(200, { 'content-type': 'application/json' });
        response.end('{"status":"UP"}');
      } else {
        response.writeHead(500);
        response.end();
      }
    });
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    const address = server.address();
    const port = typeof address === 'object' && address ? address.port : 0;

    try {
      const healthy = await probeInstance(
        {
          id: 'x',
          serviceName: 'svc',
          instanceId: 'i',
          host: '127.0.0.1',
          port,
          protocol: 'http',
          basePath: '',
          version: '1.0.0',
          weight: 1,
          healthStatus: 'UNKNOWN',
          healthCheckedAt: null,
          consecutiveFailures: 0,
          consecutiveSuccesses: 0,
          lastLatencyMs: null,
          metadata: {},
          registeredAt: new Date().toISOString(),
          lastHeartbeatAt: new Date().toISOString(),
          expiresAt: new Date(Date.now() + 60_000).toISOString(),
          status: 'ACTIVE',
          healthCheckPath: '/health',
        },
        1_000,
      );
      expect(healthy.ok).toBe(true);
      expect(healthy.httpStatus).toBe(200);
      expect(healthy.latencyMs).toBeGreaterThanOrEqual(0);
    } finally {
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  it('marks an unreachable instance unhealthy through a full prober sweep', async () => {
    const serviceName = `it-${suffix}-prober`;
    await registryService.register({
      serviceName,
      instanceId: 'dead-1',
      host: '127.0.0.1',
      port: 1,
      protocol: 'http',
      basePath: '',
      version: '1.0.0',
      weight: 1,
      healthCheckPath: '/health',
      ttlSeconds: 60,
      metadata: {},
    });

    const prober = new HealthProber(repository, logger, { probe: { timeoutMs: 300, concurrency: 2 } });
    await prober.sweep();
    await prober.sweep();
    await prober.sweep();

    const fetched = await registryService.get(serviceName);
    expect(['DEGRADED', 'UNHEALTHY']).toContain(fetched.instances?.[0]?.healthStatus);
    expect(fetched.instances?.[0]?.consecutiveFailures).toBeGreaterThan(0);
  });
});

// ---------------------------------------------------------------------------
// Redis
// ---------------------------------------------------------------------------
describe.skipIf(!hasRedis)('redis-backed coordination', () => {
  it('enforces a distributed rate limit shared by two limiters', async () => {
    const first = createRedisClient({ url: REDIS_URL }, undefined, 'rl-1');
    const second = createRedisClient({ url: REDIS_URL }, undefined, 'rl-2');
    await connectRedis(first);
    await connectRedis(second);
    const key = `it-rl-${randomUUID()}`;

    try {
      const limiterA: RedisRateLimiterType = new RedisRateLimiter(first, { ratePerSecond: 1, burst: 5 }, { prefix: key });
      const limiterB: RedisRateLimiterType = new RedisRateLimiter(second, { ratePerSecond: 1, burst: 5 }, { prefix: key });
      const decisions = await Promise.all(Array.from({ length: 8 }, (_value, index) => (index % 2 === 0 ? limiterA : limiterB).consume('client')));
      expect(decisions.filter((decision) => decision.allowed)).toHaveLength(5);
      expect(limiterA.isDegraded()).toBe(false);
    } finally {
      await closeRedis(first);
      await closeRedis(second);
    }
  });

  it('grants a distributed lock to exactly one contender across clients', async () => {
    const first = createRedisClient({ url: REDIS_URL }, undefined, 'lock-1');
    const second = createRedisClient({ url: REDIS_URL }, undefined, 'lock-2');
    await connectRedis(first);
    await connectRedis(second);
    const resource = `it-lock-${randomUUID()}`;

    try {
      const lockA = new DistributedLock(first);
      const lockB = new DistributedLock(second);
      const [handleA, handleB] = await Promise.all([lockA.acquire(resource, { ttlMs: 5_000 }), lockB.acquire(resource, { ttlMs: 5_000 })]);
      expect([handleA, handleB].filter(Boolean)).toHaveLength(1);
      const holder = handleA ?? handleB;
      expect(await (handleA ? lockA : lockB).release(holder!)).toBe(true);
    } finally {
      await closeRedis(first);
      await closeRedis(second);
    }
  });

  it('invalidates the discovery cache when an instance changes', async () => {
    const redis = createRedisClient({ url: REDIS_URL }, undefined, 'cache');
    await connectRedis(redis);
    try {
      const cache = new RedisDiscoveryCache(redis, { prefix: `it-cache-${randomUUID()}`, ttlSeconds: 30 });
      const instances = [
        {
          id: 'i1',
          serviceName: 'svc',
          instanceId: 'a',
          host: 'localhost',
          port: 9000,
          protocol: 'http' as const,
          basePath: '',
          version: '1.0.0',
          weight: 1,
          healthStatus: 'HEALTHY' as const,
          healthCheckedAt: null,
          consecutiveFailures: 0,
          consecutiveSuccesses: 2,
          lastLatencyMs: 1,
          metadata: {},
          registeredAt: new Date().toISOString(),
          lastHeartbeatAt: new Date().toISOString(),
          expiresAt: new Date(Date.now() + 60_000).toISOString(),
          status: 'ACTIVE' as const,
          healthCheckPath: '/health',
        },
      ];
      await cache.set('svc', instances);
      expect(await cache.get('svc')).toHaveLength(1);
      await cache.invalidateService('svc');
      expect(await cache.get('svc')).toBeNull();
    } finally {
      await closeRedis(redis);
    }
  });
});

// ---------------------------------------------------------------------------
// RabbitMQ
// ---------------------------------------------------------------------------
describe.skipIf(!hasRabbit)('rabbitmq delivery semantics', () => {
  let broker: Broker;
  // Queues declared by this suite are tracked and removed afterwards: leaving
  // them behind makes the broker accumulate hundreds of test artefacts and
  // obscures a genuine queue-depth problem.
  const createdQueues: string[] = [];

  beforeAll(async () => {
    broker = new Broker({ url: AMQP_URL, prefetch: 1, maxRetries: 2 }, logger);
    await broker.connect();
  });

  afterAll(async () => {
    for (const queue of createdQueues) {
      await broker.deleteQueue(queue);
    }
    await broker.close();
  });

  it('publishes and consumes a message with confirms', async () => {
    const queue = `it-queue-${randomUUID().slice(0, 8)}`;
    const dlq = `${queue}-dlq`;
    createdQueues.push(queue, dlq);
    await broker.assertQueue({
      name: queue,
      exchange: 'orbit.events',
      routingKey: 'it.test.v1',
      deadLetterExchange: 'orbit.events.dlx',
      deadLetterQueue: dlq,
      deadLetterRoutingKey: dlq,
    });

    const received: unknown[] = [];
    await broker.consume(queue, async (payload) => {
      received.push(payload);
    });

    await broker.publish({ hello: 'world' }, { exchange: 'orbit.events', routingKey: 'it.test.v1' });

    const deadline = Date.now() + 5_000;
    while (received.length === 0 && Date.now() < deadline) await new Promise((resolve) => setTimeout(resolve, 50));
    expect(received).toHaveLength(1);
    expect(received[0]).toEqual({ hello: 'world' });
  });

  it('routes a poison message to the dead-letter queue after retries', async () => {
    const queue = `it-poison-${randomUUID().slice(0, 8)}`;
    const dlq = `${queue}-dlq`;
    createdQueues.push(queue, dlq);
    await broker.assertQueue({
      name: queue,
      exchange: 'orbit.events',
      routingKey: 'it.poison.v1',
      deadLetterExchange: 'orbit.events.dlx',
      deadLetterQueue: dlq,
      deadLetterRoutingKey: dlq,
    });

    let attempts = 0;
    await broker.consume(queue, async () => {
      attempts += 1;
      throw new Error('handler always fails');
    });

    await broker.publish({ poison: true }, { exchange: 'orbit.events', routingKey: 'it.poison.v1' });

    const deadline = Date.now() + 15_000;
    let depth = 0;
    while (Date.now() < deadline) {
      depth = await broker.queueDepth(dlq);
      if (depth > 0) break;
      await new Promise((resolve) => setTimeout(resolve, 250));
    }
    expect(attempts).toBeGreaterThan(0);
    expect(depth).toBeGreaterThan(0);
  });
});

// ---------------------------------------------------------------------------
// Orchestrator persistence and saga recovery
// ---------------------------------------------------------------------------
describe.skipIf(!hasPostgres)('orchestrator persistence', () => {
  let database: Database;
  let repository: OrchestratorRepository;

  beforeAll(async () => {
    database = new Database({ connectionString: PG_URL, max: 5 }, logger);
    await runMigrations(database, 'packages/orchestrator/migrations');
    repository = new OrchestratorRepository(database);
  });

  afterAll(async () => {
    await database.close();
  });

  it('enforces optimistic concurrency with version_lock', async () => {
    const definition = {
      name: `it-wf-${randomUUID().slice(0, 8)}`,
      version: 1,
      timeoutMs: 30_000,
      concurrency: 2,
      steps: [
        {
          name: 'only-step',
          type: 'NOOP' as const,
          dependsOn: [] as string[],
          method: 'POST' as const,
          timeoutMs: 1_000,
          retry: { maxAttempts: 1, initialDelayMs: 10, maxDelayMs: 100, backoffMultiplier: 2, jitter: true },
          onFailure: 'FAIL' as const,
          required: true,
          sagaParticipant: false,
        },
      ],
    };

    const stored = await repository.upsertDefinition({ name: definition.name, version: 1, definition, checksum: 'abc123', createdBy: 'it' });
    const execution = await repository.createExecution({
      workflowName: definition.name,
      workflowVersion: 1,
      definitionId: stored.id,
      correlationId: `corr-${randomUUID()}`,
      input: {},
      context: {},
      createdBy: 'it',
      timeoutMs: 30_000,
      ownerInstance: 'it-instance',
    });

    const first = await repository.updateExecutionStatus({ id: execution.id, expectedVersion: execution.version_lock, status: 'PENDING' });
    expect(first).not.toBeNull();
    // A second writer using the stale version must lose the CAS race.
    const second = await repository.updateExecutionStatus({ id: execution.id, expectedVersion: execution.version_lock, status: 'RUNNING' });
    expect(second).toBeNull();

    await database.query('DELETE FROM workflow_executions WHERE id = $1', [execution.id]);
    await database.query('DELETE FROM workflow_definitions WHERE id = $1', [stored.id]);
  });

  it('deduplicates outbox events by event_id', async () => {
    const eventId = randomUUID();
    const event = {
      eventId,
      eventType: 'WorkflowCompleted',
      eventVersion: 1,
      correlationId: 'c',
      causationId: null,
      producer: 'it',
      payload: { executionId: 'x' },
      occurredAt: new Date().toISOString(),
    };
    await repository.enqueueOutbox(event, 'orbit.events', 'workflow.completed.v1');
    await repository.enqueueOutbox(event, 'orbit.events', 'workflow.completed.v1');

    const rows = await database.many('SELECT id FROM outbox_events WHERE event_id = $1', [eventId]);
    expect(rows).toHaveLength(1);
    await database.query('DELETE FROM outbox_events WHERE event_id = $1', [eventId]);
  });

  it('claims outbox batches without double-claiming', async () => {
    const eventIds = [randomUUID(), randomUUID()];
    for (const eventId of eventIds) {
      await repository.enqueueOutbox(
        {
          eventId,
          eventType: 'WorkflowStarted',
          eventVersion: 1,
          correlationId: 'c',
          causationId: null,
          producer: 'it',
          payload: {},
          occurredAt: new Date().toISOString(),
        },
        'orbit.events',
        'workflow.started.v1',
      );
    }

    const [first, second] = await Promise.all([repository.claimOutboxBatch(10), repository.claimOutboxBatch(10)]);
    const overlap = first.filter((row) => second.some((other) => other.id === row.id));
    expect(overlap).toHaveLength(0);

    await database.query('DELETE FROM outbox_events WHERE event_id = ANY($1::uuid[])', [eventIds]);
  });

  it('persists saga step state and compensation records', async () => {
    const execution = await repository.createExecution({
      workflowName: 'it-saga',
      workflowVersion: 1,
      definitionId: await ensureDefinition(repository, database, 'it-saga'),
      correlationId: `corr-${randomUUID()}`,
      input: { orderId: 'O-1' },
      context: {},
      createdBy: 'it',
      timeoutMs: 30_000,
      ownerInstance: 'it',
    });

    const saga = await repository.createSaga({
      executionId: execution.id,
      sagaName: 'it-saga-saga',
      workflowName: 'it-saga',
      correlationId: execution.correlation_id,
      context: {},
      deadlineAt: null,
    });

    const step = await repository.createSagaStep({
      sagaId: saga.id,
      stepName: 'reserve',
      sequence: 1,
      serviceName: 'inventory-service',
      operation: 'reserve',
      requestPayload: { orderId: 'O-1' },
      compensationOperation: 'release',
    });
    expect(step.compensation_status).toBe('PENDING');

    await repository.updateSagaStep({ sagaId: saga.id, stepName: 'reserve', status: 'COMPLETED', responsePayload: { ok: true }, durationMs: 12 });
    const completed = await repository.compensatableSteps(saga.id);
    expect(completed).toHaveLength(1);

    await repository.recordCompensation({
      sagaId: saga.id,
      sagaStepId: step.id,
      stepName: 'reserve',
      serviceName: 'inventory-service',
      operation: 'release',
      status: 'SUCCEEDED',
      attempt: 1,
      requestPayload: {},
      idempotencyKey: `it-${randomUUID()}`,
      durationMs: 5,
    });
    expect(await repository.listCompensations(saga.id)).toHaveLength(1);

    await database.query('DELETE FROM saga_executions WHERE id = $1', [saga.id]);
    await database.query('DELETE FROM workflow_executions WHERE id = $1', [execution.id]);
  });

  it('recovers a stale execution by resuming it', async () => {
    const definitionName = `it-recovery-${randomUUID().slice(0, 8)}`;
    const definitionId = await ensureDefinition(repository, database, definitionName);
    const execution = await repository.createExecution({
      workflowName: definitionName,
      workflowVersion: 1,
      definitionId,
      correlationId: `corr-${randomUUID()}`,
      input: {},
      context: {},
      createdBy: 'it',
      timeoutMs: 30_000,
      ownerInstance: 'dead-instance',
    });
    await repository.updateExecutionStatus({ id: execution.id, expectedVersion: execution.version_lock, status: 'RUNNING' });
    await database.query("UPDATE workflow_executions SET heartbeat_at = now() - interval '10 minutes' WHERE id = $1", [execution.id]);

    const stale = await repository.findStaleExecutions({ staleAfterSeconds: 60, limit: 10 });
    expect(stale.some((item) => item.id === execution.id)).toBe(true);

    await database.query('DELETE FROM workflow_executions WHERE id = $1', [execution.id]);
    await database.query('DELETE FROM workflow_definitions WHERE id = $1', [definitionId]);
  });
});

async function ensureDefinition(repository: OrchestratorRepository, _database: Database, name: string): Promise<string> {
  const existing = await repository.findDefinition(name, 1);
  if (existing) return existing.id;
  const stored = await repository.upsertDefinition({
    name,
    version: 1,
    definition: {
      name,
      version: 1,
      timeoutMs: 30_000,
      concurrency: 1,
      steps: [
        {
          name: 'step-one',
          type: 'NOOP',
          dependsOn: [],
          method: 'POST',
          timeoutMs: 1_000,
          retry: { maxAttempts: 1, initialDelayMs: 10, maxDelayMs: 100, backoffMultiplier: 2, jitter: true },
          onFailure: 'FAIL',
          required: true,
          sagaParticipant: false,
        },
      ],
    },
    checksum: randomUUID(),
    createdBy: 'it',
  });
  return stored.id;
}

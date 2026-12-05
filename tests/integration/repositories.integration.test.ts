/**
 * Repository-level integration tests.
 *
 * These exercise the SQL that unit tests cannot reach: route CRUD, identity,
 * idempotency, outbox leasing and the registry queries. They run against the
 * real PostgreSQL instance and clean up their own rows.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { randomUUID } from 'node:crypto';
import { Database, createLogger, runMigrations } from '@orbit/core';
import { GatewayRepository } from '../../packages/api-gateway/src/repository.js';
import { OrchestratorRepository } from '../../packages/orchestrator/src/repository.js';
import { RegistryRepository } from '../../packages/service-registry/src/repository.js';

const PG_URL = process.env['ORBIT_DATABASE_URL'] ?? 'postgresql://orbit:orbit_local_password@localhost:55432/orbit';
const logger = createLogger({ serviceName: 'repo-it', instanceId: randomUUID(), level: 'silent' });

async function available(): Promise<boolean> {
  try {
    const db = new Database({ connectionString: PG_URL, max: 2 }, logger);
    const health = await db.healthCheck();
    await db.close();
    return health.ok;
  } catch {
    return false;
  }
}

const ready = await available();

describe.skipIf(!ready)('GatewayRepository', () => {
  let database: Database;
  let repository: GatewayRepository;
  const suffix = randomUUID().slice(0, 8);

  beforeAll(async () => {
    database = new Database({ connectionString: PG_URL, max: 5 }, logger);
    await runMigrations(database, 'packages/service-registry/migrations');
    await runMigrations(database, 'packages/api-gateway/migrations');
    await runMigrations(database, 'packages/orchestrator/migrations');
    repository = new GatewayRepository(database);
  });

  afterAll(async () => {
    await database.query('DELETE FROM routes WHERE name LIKE $1', [`it-${suffix}%`]);
    await database.query('DELETE FROM api_keys WHERE key_prefix LIKE $1', [`it${suffix.slice(0, 6)}`]);
    await database.query('DELETE FROM clients WHERE client_id LIKE $1', [`it-${suffix}%`]);
    await database.query('DELETE FROM users WHERE email LIKE $1', [`it-${suffix}%`]);
    await database.close();
  });

  it('creates, reads, updates and deletes a route', async () => {
    const created = await repository.createRoute(
      {
        name: `it-${suffix}-route`,
        pathPrefix: `/api/v1/it-${suffix}`,
        targetService: 'payment-service',
        methods: ['GET'] as ('GET' | 'POST')[],
        stripPrefix: true,
        rewritePath: null,
        apiVersion: 'v1',
        loadBalancer: 'ROUND_ROBIN',
        timeoutMs: 3_000,
        retryPolicy: { maxAttempts: 2, initialDelayMs: 50, maxDelayMs: 500, backoffMultiplier: 2, jitter: true },
        authRequired: false,
        isActive: true,
      },
      'tester',
    );
    expect(created.id).toBeDefined();

    const fetched = await repository.findRouteById(created.id);
    expect(fetched?.name).toBe(`it-${suffix}-route`);

    const updated = await repository.updateRoute(created.id, { timeoutMs: 9_000, isActive: false });
    expect(updated?.timeoutMs).toBe(9_000);
    expect(updated?.isActive).toBe(false);

    const listed = await repository.listRoutes({ limit: 50, offset: 0, activeOnly: false, targetService: 'payment-service' });
    expect(listed.routes.some((route) => route.id === created.id)).toBe(true);

    expect(await repository.deleteRoute(created.id)).toBe(true);
    expect(await repository.findRouteById(created.id)).toBeNull();
  });

  it('rejects a duplicate route with a conflict', async () => {
    const input = {
      name: `it-${suffix}-dup`,
      pathPrefix: `/api/v1/it-${suffix}-dup`,
      targetService: 'payment-service',
      methods: ['GET'] as ('GET' | 'POST')[],
      stripPrefix: false,
      rewritePath: null,
      apiVersion: 'v1',
      loadBalancer: 'ROUND_ROBIN' as const,
      timeoutMs: 1_000,
      retryPolicy: { maxAttempts: 1, initialDelayMs: 10, maxDelayMs: 10, backoffMultiplier: 2, jitter: false },
      authRequired: false,
      isActive: true,
    };
    const first = await repository.createRoute(input, 'tester');
    await expect(repository.createRoute(input, 'tester')).rejects.toThrow(/already exists/);
    await database.query('DELETE FROM routes WHERE id = $1', [first.id]);
  });

  it('creates a user, client and API key, and resolves the key by prefix', async () => {
    const { hashPassword } = await import('@orbit/core');
    const user = await database.one<{ id: string }>(
      `INSERT INTO users (email, password_hash, role) VALUES ($1, $2, 'OPERATOR') RETURNING id`,
      [`it-${suffix}@orbit.local`, await hashPassword('Test-Password-1!')],
    );
    expect(user).not.toBeNull();
    expect(await repository.findUserByEmail(`it-${suffix}@orbit.local`)).not.toBeNull();

    const client = await repository.createClient({ clientId: `it-${suffix}`, name: 'IT Client', kind: 'EXTERNAL' });
    const key = await repository.createApiKey({
      clientId: client.id,
      name: 'it-key',
      keyPrefix: `it${suffix.slice(0, 6)}`,
      keyHash: 'a'.repeat(64),
      role: 'SERVICE',
      scopes: ['workflows:read'],
    });
    expect(key.id).toBeDefined();

    const found = await repository.findApiKeyByPrefix(`it${suffix.slice(0, 6)}`);
    expect(found).toHaveLength(1);
    expect(found[0]?.client_external_id).toBe(`it-${suffix}`);
  });

  it('rotates and revokes refresh tokens', async () => {
    const user = await database.one<{ id: string }>(
      `INSERT INTO users (email, password_hash, role) VALUES ($1, $2, 'VIEWER') RETURNING id`,
      [`it-${suffix}-rt@orbit.local`, 'scrypt$1$1$1$c2FsdA==$aGFzaA=='],
    );
    const tokenId = await repository.insertRefreshToken({ userId: user!.id, tokenHash: `hash-${suffix}`, ttlSeconds: 60 });
    const consumed = await repository.consumeRefreshToken(`hash-${suffix}`);
    expect(consumed?.user_id).toBe(user!.id);

    const rotated = await repository.insertRefreshToken({ userId: user!.id, tokenHash: `hash2-${suffix}`, ttlSeconds: 60 });
    await repository.revokeRefreshToken(tokenId, rotated);
    expect((await repository.consumeRefreshToken(`hash-${suffix}`))?.revoked_at).not.toBeNull();

    await repository.revokeAllUserTokens(user!.id);
    await repository.bumpTokenVersion(user!.id);
    const bumped = await repository.findUserById(user!.id);
    expect(bumped?.token_version).toBe(1);
  });

  it('enforces idempotency with a claim/replay lifecycle', async () => {
    const scope = `it-${suffix}`;
    const first = await repository.beginIdempotentRequest({ scope, key: 'key-1', requestHash: 'hash-a', lockSeconds: 30 });
    expect(first.acquired).toBe(true);

    // A second request with the same key while the first is in flight.
    const second = await repository.beginIdempotentRequest({ scope, key: 'key-1', requestHash: 'hash-a', lockSeconds: 30 });
    expect(second.acquired).toBe(false);
    expect(second.record?.status).toBe('IN_PROGRESS');

    await repository.completeIdempotentRequest({ scope, key: 'key-1', status: 201, body: { ok: true } });
    const replay = await repository.beginIdempotentRequest({ scope, key: 'key-1', requestHash: 'hash-a', lockSeconds: 30 });
    expect(replay.acquired).toBe(false);
    expect(replay.record?.response_status).toBe(201);
    expect(replay.record?.response_body).toEqual({ ok: true });

    await database.query('DELETE FROM idempotency_keys WHERE scope = $1', [scope]);
  });

  it('reports a system overview', async () => {
    const overview = await repository.systemOverview();
    expect(overview.routes).toBeGreaterThanOrEqual(0);
    expect(overview.users).toBeGreaterThanOrEqual(0);
  });
});

describe.skipIf(!ready)('OrchestratorRepository extra paths', () => {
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

  it('lists definitions and audits', async () => {
    const name = `it-def-${randomUUID().slice(0, 8)}`;
    const stored = await repository.upsertDefinition({
      name,
      version: 1,
      definition: {
        name,
        version: 1,
        timeoutMs: 1_000,
        concurrency: 1,
        steps: [
          {
            name: 'only',
            type: 'NOOP',
            dependsOn: [],
            method: 'POST',
            timeoutMs: 100,
            retry: { maxAttempts: 1, initialDelayMs: 10, maxDelayMs: 10, backoffMultiplier: 2, jitter: false },
            onFailure: 'FAIL',
            required: true,
            sagaParticipant: false,
          },
        ],
      },
      checksum: randomUUID(),
      createdBy: 'it',
    });

    const listed = await repository.listDefinitions({ limit: 10, offset: 0, name });
    expect(listed.items.some((item) => item.id === stored.id)).toBe(true);

    await repository.writeAudit({ action: 'it.action', resourceType: 'test', actorId: 'it-actor', metadata: { a: 1 } });
    const audits = await repository.listAudit({ limit: 10, offset: 0, actorId: 'it-actor' });
    expect(audits.items.length).toBeGreaterThanOrEqual(1);

    await database.query('DELETE FROM audit_logs WHERE actor_id = $1', ['it-actor']);
    await database.query('DELETE FROM workflow_definitions WHERE id = $1', [stored.id]);
  });

  it('reports pending saga and outbox counts', async () => {
    expect(await repository.pendingSagaCount()).toBeGreaterThanOrEqual(0);
    expect(await repository.outboxPendingCount()).toBeGreaterThanOrEqual(0);
    expect(Object.keys(await repository.activeWorkflowCounts()).length).toBeGreaterThanOrEqual(0);
  });

  it('marks an outbox row failed and reschedules it', async () => {
    const eventId = randomUUID();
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
    const [claimed] = await repository.claimOutboxBatch(1, 30, 'it');
    expect(claimed).toBeDefined();
    await repository.markOutboxFailed(claimed!.id, 'boom', 1);
    const row = await database.one<{ status: string }>('SELECT status FROM outbox_events WHERE event_id = $1', [eventId]);
    expect(row?.status).toBe('FAILED');
    await database.query('DELETE FROM outbox_events WHERE event_id = $1', [eventId]);
  });
});

describe.skipIf(!ready)('RegistryRepository extra paths', () => {
  let database: Database;
  let repository: RegistryRepository;
  const suffix = randomUUID().slice(0, 8);

  beforeAll(async () => {
    database = new Database({ connectionString: PG_URL, max: 5 }, logger);
    await runMigrations(database, 'packages/service-registry/migrations');
    repository = new RegistryRepository(database);
  });

  afterAll(async () => {
    await database.query('DELETE FROM service_instances WHERE service_name LIKE $1', [`it-${suffix}%`]);
    await database.query('DELETE FROM services WHERE name LIKE $1', [`it-${suffix}%`]);
    await database.close();
  });

  it('lists services with search and health filters', async () => {
    const serviceName = `it-${suffix}-search`;
    await repository.register({
      serviceName,
      instanceId: 'i1',
      host: 'localhost',
      port: 9200,
      protocol: 'http',
      basePath: '',
      version: '1.0.0',
      weight: 1,
      metadata: {},
      ttlSeconds: 60,
      healthCheckPath: '/health',
    });

    const bySearch = await repository.listServices({ limit: 10, offset: 0, search: serviceName, includeInstances: true });
    expect(bySearch.services.some((item) => item.name === serviceName)).toBe(true);
    expect(bySearch.services[0]?.instances?.length).toBeGreaterThan(0);

    const byStatus = await repository.listServices({ limit: 10, offset: 0, healthStatus: 'UNKNOWN', includeInstances: false });
    expect(Array.isArray(byStatus.services)).toBe(true);
  });

  it('updates metadata through re-registration', async () => {
    const serviceName = `it-${suffix}-meta`;
    await repository.register({
      serviceName,
      instanceId: 'i1',
      host: 'localhost',
      port: 9201,
      protocol: 'http',
      basePath: '',
      version: '1.0.0',
      weight: 1,
      metadata: { tier: 'one' },
      ttlSeconds: 60,
      healthCheckPath: '/health',
    });
    await repository.register({
      serviceName,
      instanceId: 'i1',
      host: 'localhost',
      port: 9201,
      protocol: 'http',
      basePath: '',
      version: '2.0.0',
      weight: 5,
      metadata: { tier: 'two' },
      ttlSeconds: 60,
      healthCheckPath: '/health',
    });
    const fetched = await repository.findByInstance(serviceName, 'i1');
    expect(fetched?.version).toBe('2.0.0');
    expect(fetched?.weight).toBe(5);
    expect(fetched?.metadata).toEqual({ tier: 'two' });
  });

  it('finds discovery candidates by version and protocol', async () => {
    const serviceName = `it-${suffix}-discover`;
    await repository.register({
      serviceName,
      instanceId: 'v1',
      host: 'localhost',
      port: 9202,
      protocol: 'http',
      basePath: '',
      version: '1.0.0',
      weight: 1,
      metadata: {},
      ttlSeconds: 60,
      healthCheckPath: '/health',
    });
    await database.query(
      "UPDATE service_instances SET health_status = 'HEALTHY' WHERE service_name = $1",
      [serviceName],
    );
    const byVersion = await repository.discover(serviceName, { version: '1.0.0', limit: 10 });
    expect(byVersion).toHaveLength(1);
    const wrongVersion = await repository.discover(serviceName, { version: '9.9.9', limit: 10 });
    expect(wrongVersion).toHaveLength(0);
    expect(await repository.discover('does-not-exist', { limit: 10 })).toBeNull();
  });

  it('counts health summary and prunes old checks', async () => {
    const summary = await repository.healthSummary();
    expect(summary.totalServices).toBeGreaterThanOrEqual(0);
    expect(await repository.pruneHealthChecks(0)).toBeGreaterThanOrEqual(0);
  });
});

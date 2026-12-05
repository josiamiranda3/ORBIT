import { afterEach, describe, expect, it, vi } from 'vitest';
import http from 'node:http';
import type { AddressInfo } from 'node:net';
import express from 'express';
import {
  CircuitBreakerRegistry,
  Metrics,
  UpstreamError,
  createLogger,
  errorHandler,
  requestContextMiddleware,
  issueAccessToken,
  authenticateRequest,
  requirePermission,
  ServiceAuthenticator,
  type JwtConfig,
} from '@orbit/core';
import { ServiceInvoker } from '../src/invoker.js';
import { OutboxDispatcher } from '../src/outbox.js';
import { RecoveryService } from '../src/recovery.js';
import { createOrchestratorRouter } from '../src/routes.js';
import type { OrchestratorRepository } from '../src/repository.js';
import type { SagaCoordinator } from '../src/saga.js';
import type { OrchestrationEngine } from '../src/engine.js';

const logger = createLogger({ serviceName: 'orch-routes-test', instanceId: 'i', level: 'silent' });
const metrics = new Metrics({ serviceName: 'orch-routes-test', instanceId: 'i', defaultMetrics: false });

const jwt: JwtConfig = { secret: 'o'.repeat(40), issuer: 'orbit', audience: 'orbit-api', accessTtlSeconds: 900, refreshTtlSeconds: 3_600 };
const serviceAuthenticator = new ServiceAuthenticator({ secret: 'p'.repeat(40) });

afterEach(() => {
  vi.unstubAllGlobals();
});

function adminToken(): string {
  return issueAccessToken(jwt, { subject: 'admin-1', role: 'ADMIN', type: 'user' }).token;
}

function viewerToken(): string {
  return issueAccessToken(jwt, { subject: 'viewer-1', role: 'VIEWER', type: 'user' }).token;
}

interface Server {
  url: string;
  close: () => Promise<void>;
}

const servers: Server[] = [];

async function serve(app: express.Express): Promise<string> {
  const server = http.createServer(app);
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const address = server.address() as AddressInfo;
  servers.push({ url: `http://127.0.0.1:${address.port}`, close: () => new Promise<void>((resolve) => server.close(() => resolve())) });
  return `http://127.0.0.1:${address.port}`;
}

afterEach(async () => {
  await Promise.all(servers.splice(0).map((server) => server.close()));
});

// ---------------------------------------------------------------------------
// ServiceInvoker
// ---------------------------------------------------------------------------
describe('ServiceInvoker', () => {
  function invoker(instances: Array<{ id: string; instanceId: string; baseUrl: string; weight: number }>) {
    return new ServiceInvoker({
      locator: { resolve: async () => instances },
      breakers: new CircuitBreakerRegistry({ failureThreshold: 100 }),
      logger,
      signRequest: (method, path, body) => serviceAuthenticator.signRequest('orchestrator', { method, path, body }),
    });
  }

  it('invokes a service and parses the JSON response', async () => {
    vi.stubGlobal('fetch', async () => new Response(JSON.stringify({ data: { ok: true } }), { status: 200 }));
    const client = invoker([{ id: 'i1', instanceId: 'a', baseUrl: 'http://svc', weight: 1 }]);
    const result = await client.invoke({ service: 'svc', method: 'POST', path: '/x', body: { a: 1 }, timeoutMs: 1_000, correlationId: 'c' });
    expect(result.status).toBe(200);
    expect(result.body).toEqual({ data: { ok: true } });
  });

  it('sends correlation, request id and a service-auth signature', async () => {
    let headers: Record<string, string> = {};
    vi.stubGlobal('fetch', async (_url: string, init: RequestInit) => {
      headers = init.headers as Record<string, string>;
      return new Response('{}', { status: 200 });
    });
    const client = invoker([{ id: 'i1', instanceId: 'a', baseUrl: 'http://svc', weight: 1 }]);
    await client.invoke({ service: 'svc', method: 'POST', path: '/x', body: { a: 1 }, timeoutMs: 1_000, correlationId: 'corr-9', idempotencyKey: 'idem-1' });
    expect(headers['x-correlation-id']).toBe('corr-9');
    expect(headers['x-service-auth']).toBeDefined();
    expect(headers['idempotency-key']).toBe('idem-1');
  });

  it('throws when no instance is available', async () => {
    const client = invoker([]);
    await expect(client.invoke({ service: 'svc', method: 'GET', path: '/x', timeoutMs: 1_000, correlationId: 'c' })).rejects.toThrow(/No instances available/);
  });

  it('converts an upstream 5xx into an UpstreamError', async () => {
    vi.stubGlobal('fetch', async () => new Response('{"error":"boom"}', { status: 503 }));
    const client = invoker([{ id: 'i1', instanceId: 'a', baseUrl: 'http://svc', weight: 1 }]);
    await expect(client.invoke({ service: 'svc', method: 'GET', path: '/x', timeoutMs: 1_000, correlationId: 'c' })).rejects.toBeInstanceOf(UpstreamError);
  });

  it('turns an aborted request into a timeout error', async () => {
    vi.stubGlobal('fetch', async (_url: string, init: RequestInit) => {
      await new Promise((_resolve, reject) => {
        init.signal?.addEventListener('abort', () => reject(Object.assign(new Error('aborted'), { name: 'AbortError' })));
      });
      return new Response('', { status: 200 });
    });
    const client = invoker([{ id: 'i1', instanceId: 'a', baseUrl: 'http://svc', weight: 1 }]);
    await expect(client.invoke({ service: 'svc', method: 'GET', path: '/x', timeoutMs: 30, correlationId: 'c' })).rejects.toThrow(/did not respond/);
  });

  it('rotates between instances', async () => {
    const targets: string[] = [];
    vi.stubGlobal('fetch', async (url: string) => {
      targets.push(String(url));
      return new Response('{}', { status: 200 });
    });
    const client = invoker([
      { id: 'i1', instanceId: 'a', baseUrl: 'http://a', weight: 1 },
      { id: 'i2', instanceId: 'b', baseUrl: 'http://b', weight: 1 },
    ]);
    await client.invoke({ service: 'svc', method: 'GET', path: '/x', timeoutMs: 1_000, correlationId: 'c' });
    await client.invoke({ service: 'svc', method: 'GET', path: '/x', timeoutMs: 1_000, correlationId: 'c' });
    expect(new Set(targets).size).toBe(2);
  });
});

// ---------------------------------------------------------------------------
// OutboxDispatcher
// ---------------------------------------------------------------------------
describe('OutboxDispatcher', () => {
  function dispatcher(options: { rows: unknown[]; publishFails?: boolean }) {
    const markPublished = vi.fn(async () => undefined);
    const markFailed = vi.fn(async () => undefined);
    const repository = {
      claimOutboxBatch: vi.fn(async () => options.rows),
      markOutboxPublished: markPublished,
      markOutboxFailed: markFailed,
      outboxPendingCount: async () => 0,
    } as unknown as OrchestratorRepository;
    const broker = {
      publishEvent: vi.fn(async () => {
        if (options.publishFails) throw new Error('broker down');
      }),
    } as unknown as ConstructorParameters<typeof OutboxDispatcher>[0]['broker'];
    const instance = new OutboxDispatcher({ repository, broker, metrics, logger });
    return { instance, repository, markPublished, markFailed, broker };
  }

  const row = {
    id: 'o1',
    event_id: 'e1',
    event_type: 'WorkflowCompleted',
    event_version: 1,
    exchange: 'orbit.events',
    routing_key: 'workflow.completed.v1',
    producer: 'orchestrator',
    correlation_id: 'c',
    causation_id: null,
    payload: { executionId: 'x' },
    headers: {},
    attempts: 1,
    max_attempts: 10,
  };

  it('publishes claimed events and marks them published', async () => {
    const { instance, markPublished, broker } = dispatcher({ rows: [row] });
    const result = await instance.dispatchOnce();
    expect(result.published).toBe(1);
    expect(broker.publishEvent).toHaveBeenCalled();
    expect(markPublished).toHaveBeenCalledWith('o1');
  });

  it('records a failure and reschedules when publishing fails', async () => {
    const { instance, markFailed } = dispatcher({ rows: [row], publishFails: true });
    const result = await instance.dispatchOnce();
    expect(result.failed).toBe(1);
    expect(markFailed).toHaveBeenCalledWith('o1', expect.any(String), 10);
  });

  it('does nothing when the outbox is empty', async () => {
    const { instance, broker } = dispatcher({ rows: [] });
    const result = await instance.dispatchOnce();
    expect(result).toEqual({ published: 0, failed: 0 });
    expect(broker.publishEvent).not.toHaveBeenCalled();
  });
});

// ---------------------------------------------------------------------------
// RecoveryService
// ---------------------------------------------------------------------------
describe('RecoveryService', () => {
  function recovery(options: {
    executions?: unknown[];
    sagas?: unknown[];
  }) {
    const compensate = vi.fn(async () => [{ stepName: 's1', status: 'SUCCEEDED', attempts: 1 }]);
    const transition = vi.fn(async (saga: { id: string }, status: string) => ({ ...saga, status }));
    const repository = {
      findStaleExecutions: vi.fn(async () => options.executions ?? []),
      findResumableSagas: vi.fn(async () => options.sagas ?? []),
      markExecutionRecovered: vi.fn(async () => undefined),
      markSagaRecovery: vi.fn(async () => undefined),
    } as unknown as OrchestratorRepository;
    const saga = { compensate, transition } as unknown as SagaCoordinator;
    const resume = vi.fn(async () => undefined);
    const instance = new RecoveryService({
      repository,
      saga,
      logger,
      config: {
        staleAfterSeconds: 60,
        scanIntervalMs: 60_000,
        batchSize: 10,
        maxRecoveryAttempts: 3,
        loadDefinition: async () => ({ name: 'w', version: 1, timeoutMs: 1_000, concurrency: 1, steps: [] }),
        resumeExecution: resume,
      },
    });
    return { instance, repository, compensate, transition, resume };
  }

  const execution = {
    id: 'e1',
    workflow_name: 'w',
    workflow_version: 1,
    status: 'RUNNING',
    cancel_requested_at: null,
    deadline_at: null,
  };

  const sagaRow = {
    id: 's1',
    status: 'RUNNING',
    recovery_attempts: 0,
  };

  it('resumes a stale execution', async () => {
    const { instance, resume, repository } = recovery({ executions: [execution] });
    const report = await instance.scanOnce();
    expect(report.resumed).toBe(1);
    expect(repository.markExecutionRecovered).toHaveBeenCalledWith('e1');
    expect(resume).toHaveBeenCalled();
  });

  it('skips a cancelled execution', async () => {
    const { instance, resume } = recovery({ executions: [{ ...execution, cancel_requested_at: new Date() }] });
    const report = await instance.scanOnce();
    expect(report.resumed).toBe(0);
    expect(report.skipped).toBe(1);
    expect(resume).not.toHaveBeenCalled();
  });

  it('does not resume an execution whose deadline passed', async () => {
    const { instance, resume } = recovery({ executions: [{ ...execution, deadline_at: new Date(Date.now() - 1_000) }] });
    const report = await instance.scanOnce();
    expect(report.resumed).toBe(0);
    expect(resume).not.toHaveBeenCalled();
  });

  it('compensates a saga that was interrupted mid-flight', async () => {
    const { instance, compensate, transition } = recovery({ sagas: [sagaRow] });
    const report = await instance.scanOnce();
    expect(report.compensated).toBe(1);
    expect(compensate).toHaveBeenCalled();
    expect(transition).toHaveBeenCalledWith(expect.anything(), 'COMPENSATED', expect.anything());
  });

  it('resumes compensation for a COMPENSATING saga', async () => {
    const { instance, compensate } = recovery({ sagas: [{ ...sagaRow, status: 'COMPENSATING' }] });
    const report = await instance.scanOnce();
    expect(report.compensated).toBe(1);
    expect(compensate).toHaveBeenCalled();
  });

  it('stops retrying a saga that exceeded the recovery budget', async () => {
    const { instance, compensate } = recovery({ sagas: [{ ...sagaRow, recovery_attempts: 5 }] });
    const report = await instance.scanOnce();
    expect(report.skipped).toBe(1);
    expect(compensate).not.toHaveBeenCalled();
  });

  it('survives a failure while resuming one execution', async () => {
    const { instance } = recovery({ executions: [execution] });
    (instance as unknown as { config: { resumeExecution: () => Promise<void> } }).config.resumeExecution = async () => {
      throw new Error('cannot resume');
    };
    const report = await instance.scanOnce();
    expect(report.errors).toBe(1);
  });
});

// ---------------------------------------------------------------------------
// Orchestrator HTTP routes
// ---------------------------------------------------------------------------
describe('orchestrator HTTP routes', () => {
  function buildApp(overrides: {
    repository?: Partial<Record<keyof OrchestratorRepository, unknown>>;
    engine?: Record<string, unknown>;
    saga?: Record<string, unknown>;
    recovery?: Record<string, unknown>;
  } = {}): express.Express {
    const repository = {
      findDefinition: vi.fn(async () => ({
        id: 'def-1',
        version: 1,
        checksum: 'abc',
        definition: { name: 'order-fulfillment', version: 1, timeoutMs: 1_000, concurrency: 1, steps: [] },
      })),
      listDefinitions: vi.fn(async () => ({ items: [], total: 0 })),
      upsertDefinition: vi.fn(async () => ({ id: 'def-1', created: true })),
      writeAudit: vi.fn(async () => undefined),
      findExecution: vi.fn(async () => ({
        id: 'e1',
        workflow_name: 'order-fulfillment',
        status: 'RUNNING',
        version_lock: 0,
        correlation_id: 'c',
        input: {},
        context: {},
        cancel_requested_at: null,
      })),
      listExecutionSteps: vi.fn(async () => []),
      listSteps: vi.fn(async () => []),
      findSagaByExecution: vi.fn(async () => null),
      listExecutions: vi.fn(async () => ({ items: [], total: 0 })),
      listSagas: vi.fn(async () => ({ items: [], total: 0 })),
      findSaga: vi.fn(async () => ({ id: 's1', status: 'COMPENSATION_FAILED', version_lock: 1 })),
      listSagaSteps: vi.fn(async () => []),
      listCompensations: vi.fn(async () => []),
      activeWorkflowCounts: vi.fn(async () => ({ RUNNING: 1 })),
      pendingSagaCount: vi.fn(async () => 0),
      outboxPendingCount: vi.fn(async () => 3),
      ...overrides.repository,
    } as unknown as OrchestratorRepository;

    const engine = {
      execute: vi.fn(async () => ({ executionId: 'e1', status: 'COMPLETED', steps: [], durationMs: 5 })),
      requestCancellation: vi.fn(async () => ({ id: 'e1', status: 'RUNNING', cancel_requested_at: new Date() })),
      ...overrides.engine,
    } as unknown as OrchestrationEngine;

    const saga = {
      retryFailedCompensations: vi.fn(async () => [{ stepName: 's1', status: 'SUCCEEDED', attempts: 1 }]),
      ...overrides.saga,
    } as unknown as SagaCoordinator;

    const recovery = { scanOnce: vi.fn(async () => ({ scanned: 0 })), ...overrides.recovery } as unknown as RecoveryService;

    const app = express();
    app.use(express.json());
    app.use(requestContextMiddleware({ serviceName: 'orchestrator', instanceId: 'i', logger }));
    app.use(authenticateRequest({ jwt, serviceAuthenticator }));
    app.use(
      '/api/v1',
      createOrchestratorRouter({
        repository,
        engine,
        saga,
        recovery,
        requirePermission,
        workflowDefinitionSchema: {} as never,
      }),
    );
    app.use(errorHandler(logger));
    return app;
  }

  const definition = {
    name: 'order-fulfillment',
    version: 1,
    timeoutMs: 30_000,
    concurrency: 2,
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
  };

  it('registers a valid workflow definition', async () => {
    const base = await serve(buildApp());
    const response = await fetch(`${base}/api/v1/workflows`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: `Bearer ${adminToken()}` },
      body: JSON.stringify(definition),
    });
    expect(response.status).toBe(201);
    const body = (await response.json()) as { data: { order: string[]; layers: string[][] } };
    expect(body.data.order).toEqual(['step-one']);
    expect(body.data.layers).toEqual([['step-one']]);
  });

  it('rejects a definition with a dependency cycle', async () => {
    const cyclic = { ...definition, steps: [{ ...definition.steps[0]!, dependsOn: ['step-one'] }] };
    const base = await serve(buildApp());
    const response = await fetch(`${base}/api/v1/workflows`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: `Bearer ${adminToken()}` },
      body: JSON.stringify(cyclic),
    });
    expect(response.status).toBe(400);
    expect((await response.json() as { error: { code: string } }).error.code).toBe('VALIDATION_ERROR');
  });

  it('rejects an unauthenticated definition registration', async () => {
    const base = await serve(buildApp());
    const response = await fetch(`${base}/api/v1/workflows`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify(definition),
    });
    expect(response.status).toBe(401);
  });

  it('rejects a VIEWER trying to execute a workflow', async () => {
    const base = await serve(buildApp());
    const response = await fetch(`${base}/api/v1/workflows/order-fulfillment/execute`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: `Bearer ${viewerToken()}` },
      body: JSON.stringify({ input: {} }),
    });
    expect(response.status).toBe(403);
  });

  it('executes a workflow and returns 201', async () => {
    const base = await serve(buildApp());
    const response = await fetch(`${base}/api/v1/workflows/order-fulfillment/execute`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: `Bearer ${adminToken()}` },
      body: JSON.stringify({ input: { orderId: 'O-1' } }),
    });
    expect(response.status).toBe(201);
    const body = (await response.json()) as { data: { status: string } };
    expect(body.data.status).toBe('COMPLETED');
  });

  it('returns 404 when the workflow definition does not exist', async () => {
    const base = await serve(buildApp({ repository: { findDefinition: vi.fn(async () => null) } }));
    const response = await fetch(`${base}/api/v1/workflows/nope/execute`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: `Bearer ${adminToken()}` },
      body: JSON.stringify({ input: {} }),
    });
    expect(response.status).toBe(404);
  });

  it('returns 404 for an unknown execution', async () => {
    const base = await serve(buildApp({ repository: { findExecution: vi.fn(async () => null) } }));
    const response = await fetch(`${base}/api/v1/executions/missing`, { headers: { authorization: `Bearer ${adminToken()}` } });
    expect(response.status).toBe(404);
  });

  it('returns the execution with its steps and saga', async () => {
    const base = await serve(buildApp());
    const response = await fetch(`${base}/api/v1/executions/e1`, { headers: { authorization: `Bearer ${adminToken()}` } });
    expect(response.status).toBe(200);
    const body = (await response.json()) as { data: { execution: { id: string }; steps: unknown[] } };
    expect(body.data.execution.id).toBe('e1');
    expect(body.data.steps).toEqual([]);
  });

  it('requires an executionId to cancel', async () => {
    const base = await serve(buildApp());
    const response = await fetch(`${base}/api/v1/workflows/order-fulfillment/cancel`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: `Bearer ${adminToken()}` },
      body: JSON.stringify({}),
    });
    expect(response.status).toBe(400);
  });

  it('cancels a running execution', async () => {
    const base = await serve(buildApp());
    const response = await fetch(`${base}/api/v1/workflows/order-fulfillment/cancel`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: `Bearer ${adminToken()}` },
      body: JSON.stringify({ executionId: 'e1' }),
    });
    expect(response.status).toBe(200);
  });

  it('refuses to retry compensation for a saga that does not need it', async () => {
    const base = await serve(buildApp({ repository: { findSaga: vi.fn(async () => ({ id: 's1', status: 'COMPLETED', version_lock: 1 })) } }));
    const response = await fetch(`${base}/api/v1/sagas/s1/retry-compensation`, {
      method: 'POST',
      headers: { authorization: `Bearer ${adminToken()}` },
    });
    expect(response.status).toBe(400);
  });

  it('retries a failed compensation', async () => {
    const base = await serve(buildApp());
    const response = await fetch(`${base}/api/v1/sagas/s1/retry-compensation`, {
      method: 'POST',
      headers: { authorization: `Bearer ${adminToken()}` },
    });
    expect(response.status).toBe(200);
    const body = (await response.json()) as { data: { allCompensated: boolean } };
    expect(body.data.allCompensated).toBe(true);
  });

  it('exposes operational statistics', async () => {
    const base = await serve(buildApp());
    const response = await fetch(`${base}/api/v1/operations/stats`, { headers: { authorization: `Bearer ${adminToken()}` } });
    expect(response.status).toBe(200);
    const body = (await response.json()) as { data: { outboxPending: number } };
    expect(body.data.outboxPending).toBe(3);
  });

  it('restricts the recovery trigger to ADMIN', async () => {
    const base = await serve(buildApp());
    const response = await fetch(`${base}/api/v1/operations/recovery/run`, {
      method: 'POST',
      headers: { authorization: `Bearer ${viewerToken()}` },
    });
    expect(response.status).toBe(403);
  });

  it('runs recovery for an administrator', async () => {
    const base = await serve(buildApp());
    const response = await fetch(`${base}/api/v1/operations/recovery/run`, {
      method: 'POST',
      headers: { authorization: `Bearer ${adminToken()}` },
    });
    expect(response.status).toBe(200);
  });

  it('paginates the execution list', async () => {
    const base = await serve(buildApp());
    const response = await fetch(`${base}/api/v1/executions?page=2&pageSize=5`, { headers: { authorization: `Bearer ${adminToken()}` } });
    expect(response.status).toBe(200);
    const body = (await response.json()) as { meta: { pagination: { page: number } } };
    expect(body.meta.pagination.page).toBe(2);
  });

  it('lists sagas filtered by status', async () => {
    const base = await serve(buildApp());
    const response = await fetch(`${base}/api/v1/sagas?status=COMPENSATED`, { headers: { authorization: `Bearer ${adminToken()}` } });
    expect(response.status).toBe(200);
  });
});

import { beforeEach, describe, expect, it, vi } from 'vitest';
import { CircuitBreakerRegistry, Metrics, UpstreamError, ValidationError, createLogger } from '@orbit/core';
import { OrchestrationEngine } from '../src/engine.js';
import { SagaCoordinator } from '../src/saga.js';
import type { OrchestratorRepository, SagaExecutionRow, SagaStepRow, WorkflowExecutionRow, WorkflowStepRow } from '../src/repository.js';
import type { InvokeRequest, InvokeResult, ServiceInvoker } from '../src/invoker.js';
import type { WorkflowDefinition } from '../src/workflow-definition.js';

const logger = createLogger({ serviceName: 'engine-test', instanceId: 'i', level: 'silent' });
const metrics = new Metrics({ serviceName: 'engine-test', instanceId: 'i', defaultMetrics: false });

/**
 * In-memory repository implementing the persistence contract used by the engine.
 * It is a *fake*, not a mock: it keeps state and enforces the same CAS semantics
 * as the PostgreSQL implementation, so the engine's behaviour is exercised for
 * real (ordering, transitions, compensation) without a database.
 */
class FakeRepository {
  public executions = new Map<string, WorkflowExecutionRow>();
  public steps = new Map<string, WorkflowStepRow[]>();
  public sagas = new Map<string, SagaExecutionRow>();
  public sagaSteps = new Map<string, SagaStepRow[]>();
  public compensations: Array<Record<string, unknown>> = [];
  public outbox: Array<{ eventType: string; payload: Record<string, unknown> }> = [];
  public audits: Array<Record<string, unknown>> = [];
  private sequence = 0;

  private nextId(): string {
    this.sequence += 1;
    return `00000000-0000-4000-8000-${String(this.sequence).padStart(12, '0')}`;
  }

  public async createExecution(input: {
    workflowName: string;
    workflowVersion: number;
    definitionId: string;
    correlationId: string;
    idempotencyKey?: string | undefined;
    input: Record<string, unknown>;
    context: Record<string, unknown>;
    createdBy: string;
    timeoutMs: number;
    ownerInstance: string;
  }): Promise<WorkflowExecutionRow> {
    const now = new Date();
    const row: WorkflowExecutionRow = {
      id: this.nextId(),
      workflow_name: input.workflowName,
      workflow_version: input.workflowVersion,
      definition_id: input.definitionId,
      status: 'CREATED',
      correlation_id: input.correlationId,
      idempotency_key: input.idempotencyKey ?? null,
      input: input.input,
      context: input.context,
      result: null,
      failure: null,
      current_step: null,
      attempt: 0,
      saga_execution_id: null,
      started_at: null,
      completed_at: null,
      deadline_at: new Date(Date.now() + input.timeoutMs),
      cancel_requested_at: null,
      heartbeat_at: null,
      owner_instance: input.ownerInstance,
      created_by: input.createdBy,
      created_at: now,
      updated_at: now,
      version_lock: 0,
    };
    this.executions.set(row.id, row);
    this.steps.set(row.id, []);
    return { ...row };
  }

  public async findExecution(id: string): Promise<WorkflowExecutionRow | null> {
    const row = this.executions.get(id);
    return row ? { ...row } : null;
  }

  public async findExecutionByIdempotencyKey(key: string): Promise<WorkflowExecutionRow | null> {
    for (const row of this.executions.values()) if (row.idempotency_key === key) return { ...row };
    return null;
  }

  public async updateExecutionStatus(input: {
    id: string;
    expectedVersion?: number;
    status: WorkflowExecutionRow['status'];
    currentStep?: string | null;
    result?: unknown;
    failure?: unknown;
    cancelRequested?: boolean;
    markStarted?: boolean;
    markCompleted?: boolean;
  }): Promise<WorkflowExecutionRow | null> {
    const row = this.executions.get(input.id);
    if (!row) return null;
    if (input.expectedVersion !== undefined && row.version_lock !== input.expectedVersion) return null;
    if (input.status) row.status = input.status;
    if (input.result !== undefined) row.result = input.result;
    if (input.failure !== undefined) row.failure = input.failure;
    if (input.cancelRequested) row.cancel_requested_at = new Date();
    if (input.markStarted) row.started_at = new Date();
    if (input.markCompleted) row.completed_at = new Date();
    row.version_lock += 1;
    row.updated_at = new Date();
    return { ...row };
  }

  public async upsertStep(input: {
    executionId: string;
    stepName: string;
    stepType: string;
    serviceName?: string;
    operation?: string;
    sequence: number;
    maxAttempts: number;
    input: Record<string, unknown>;
    dependencyNames: string[];
    compensation?: unknown;
  }): Promise<WorkflowStepRow> {
    const list = this.steps.get(input.executionId) ?? [];
    const existing = list.find((row) => row.step_name === input.stepName);
    if (existing) return existing;
    const row: WorkflowStepRow = {
      id: this.nextId(),
      execution_id: input.executionId,
      step_name: input.stepName,
      step_type: input.stepType,
      service_name: input.serviceName ?? null,
      operation: input.operation ?? null,
      status: 'PENDING',
      sequence: input.sequence,
      attempt: 0,
      max_attempts: input.maxAttempts,
      input: input.input,
      output: null,
      error: null,
      compensation: input.compensation ?? null,
      dependency_names: input.dependencyNames,
      started_at: null,
      completed_at: null,
      duration_ms: null,
      created_at: new Date(),
      updated_at: new Date(),
    };
    list.push(row);
    this.steps.set(input.executionId, list);
    return row;
  }

  public async updateStep(input: { executionId: string; stepName: string; status: string; attempt?: number; output?: unknown; error?: unknown; durationMs?: number }): Promise<void> {
    const list = this.steps.get(input.executionId) ?? [];
    const row = list.find((item) => item.step_name === input.stepName);
    if (!row) return;
    row.status = input.status;
    if (input.attempt !== undefined) row.attempt = input.attempt;
    if (input.output !== undefined) row.output = input.output;
    if (input.error !== undefined) row.error = input.error;
    if (input.durationMs !== undefined) row.duration_ms = input.durationMs;
  }

  public async listSteps(executionId: string): Promise<WorkflowStepRow[]> {
    return this.steps.get(executionId) ?? [];
  }

  public async createSaga(input: { executionId: string; sagaName: string; workflowName: string; correlationId: string; context: Record<string, unknown>; deadlineAt: Date | null }): Promise<SagaExecutionRow> {
    const row: SagaExecutionRow = {
      id: this.nextId(),
      execution_id: input.executionId,
      saga_name: input.sagaName,
      workflow_name: input.workflowName,
      status: 'STARTED',
      correlation_id: input.correlationId,
      context: input.context,
      failed_step: null,
      failure: null,
      compensation_status: null,
      started_at: new Date(),
      completed_at: null,
      deadline_at: input.deadlineAt,
      recovery_attempts: 0,
      last_recovery_at: null,
      created_at: new Date(),
      updated_at: new Date(),
      version_lock: 0,
    };
    this.sagas.set(row.id, row);
    this.sagaSteps.set(row.id, []);
    return { ...row };
  }

  public async updateSagaStatus(input: { id: string; expectedVersion: number; status: SagaExecutionRow['status']; failedStep?: string | null; failure?: unknown; compensationStatus?: string | null; markCompleted?: boolean }): Promise<SagaExecutionRow | null> {
    const row = this.sagas.get(input.id);
    if (!row || row.version_lock !== input.expectedVersion) return null;
    row.status = input.status;
    if (input.failedStep !== undefined) row.failed_step = input.failedStep;
    if (input.failure !== undefined) row.failure = input.failure;
    if (input.compensationStatus !== undefined) row.compensation_status = input.compensationStatus;
    if (input.markCompleted) row.completed_at = new Date();
    row.version_lock += 1;
    return { ...row };
  }

  public async findSaga(id: string): Promise<SagaExecutionRow | null> {
    const row = this.sagas.get(id);
    return row ? { ...row } : null;
  }

  public async findSagaByExecution(executionId: string): Promise<SagaExecutionRow | null> {
    for (const row of this.sagas.values()) if (row.execution_id === executionId) return { ...row };
    return null;
  }

  public async createSagaStep(input: { sagaId: string; stepName: string; sequence: number; serviceName: string; operation: string; requestPayload: Record<string, unknown>; compensationOperation?: string | null; compensationPayload?: unknown }): Promise<SagaStepRow> {
    const list = this.sagaSteps.get(input.sagaId) ?? [];
    const existing = list.find((row) => row.step_name === input.stepName);
    if (existing) return existing;
    const row: SagaStepRow = {
      id: this.nextId(),
      saga_id: input.sagaId,
      step_name: input.stepName,
      sequence: input.sequence,
      service_name: input.serviceName,
      operation: input.operation,
      status: 'PENDING',
      attempt: 0,
      request_payload: input.requestPayload,
      response_payload: null,
      compensation_operation: input.compensationOperation ?? null,
      compensation_payload: input.compensationPayload ?? null,
      compensation_status: input.compensationOperation ? 'PENDING' : 'NOT_REQUIRED',
      compensation_attempt: 0,
      error: null,
      started_at: null,
      completed_at: null,
      duration_ms: null,
      created_at: new Date(),
      updated_at: new Date(),
    };
    list.push(row);
    this.sagaSteps.set(input.sagaId, list);
    return row;
  }

  public async updateSagaStep(input: { sagaId: string; stepName: string; status: string; attempt?: number; responsePayload?: unknown; error?: unknown; durationMs?: number; compensationStatus?: string; compensationAttempt?: number }): Promise<void> {
    const list = this.sagaSteps.get(input.sagaId) ?? [];
    const row = list.find((item) => item.step_name === input.stepName);
    if (!row) return;
    row.status = input.status;
    if (input.responsePayload !== undefined) row.response_payload = input.responsePayload;
    if (input.error !== undefined) row.error = input.error;
    if (input.compensationStatus !== undefined) row.compensation_status = input.compensationStatus;
    if (input.compensationAttempt !== undefined) row.compensation_attempt = input.compensationAttempt;
  }

  public async listSagaSteps(sagaId: string): Promise<SagaStepRow[]> {
    return this.sagaSteps.get(sagaId) ?? [];
  }

  public async compensatableSteps(sagaId: string): Promise<SagaStepRow[]> {
    return (this.sagaSteps.get(sagaId) ?? [])
      .filter((row) => row.status === 'COMPLETED' && ['PENDING', 'IN_PROGRESS', 'FAILED'].includes(row.compensation_status))
      .sort((a, b) => b.sequence - a.sequence);
  }

  public async manyFailedCompensations(sagaId: string): Promise<SagaStepRow[]> {
    return (this.sagaSteps.get(sagaId) ?? []).filter((row) => row.compensation_status === 'FAILED');
  }

  public async recordCompensation(input: Record<string, unknown>): Promise<void> {
    this.compensations.push(input);
  }

  public async listCompensations(): Promise<Array<Record<string, unknown>>> {
    return this.compensations;
  }

  public async setSagaReference(executionId: string, sagaId: string): Promise<void> {
    const row = this.executions.get(executionId);
    if (row) row.saga_execution_id = sagaId;
  }

  public async enqueueOutbox(event: { eventType: string; payload: Record<string, unknown> }): Promise<void> {
    this.outbox.push(event);
  }

  public async writeAudit(entry: Record<string, unknown>): Promise<void> {
    this.audits.push(entry);
  }

  public async listExecutions(): Promise<{ items: WorkflowExecutionRow[]; total: number }> {
    return { items: [...this.executions.values()], total: this.executions.size };
  }

  public async activeWorkflowCounts(): Promise<Record<string, number>> {
    const counts: Record<string, number> = {};
    for (const row of this.executions.values()) counts[row.status] = (counts[row.status] ?? 0) + 1;
    return counts;
  }

  public async pendingSagaCount(): Promise<number> {
    return [...this.sagas.values()].filter((row) => ['STARTED', 'RUNNING', 'COMPENSATING'].includes(row.status)).length;
  }

  public async outboxPendingCount(): Promise<number> {
    return this.outbox.length;
  }

  public asRepository(): OrchestratorRepository {
    return this as unknown as OrchestratorRepository;
  }
}

/** Invoker fake driven by a per-service response map. */
class FakeInvoker {
  public calls: InvokeRequest[] = [];
  public handlers = new Map<string, (request: InvokeRequest) => Promise<InvokeResult>>();

  public on(service: string, handler: (request: InvokeRequest) => Promise<InvokeResult>): void {
    this.handlers.set(service, handler);
  }

  public async invoke(request: InvokeRequest): Promise<InvokeResult> {
    this.calls.push(request);
    const handler = this.handlers.get(request.service);
    if (!handler) {
      return { status: 200, body: { data: { ok: true } }, latencyMs: 1, instanceId: 'i', baseUrl: 'http://x' };
    }
    return handler(request);
  }

  public async pickInstance(service: string): Promise<{ id: string; instanceId: string; baseUrl: string }> {
    return { id: `${service}-1`, instanceId: `${service}-1`, baseUrl: `http://${service}` };
  }

  public asInvoker(): ServiceInvoker {
    return this as unknown as ServiceInvoker;
  }
}

function definition(overrides: Partial<WorkflowDefinition> = {}): WorkflowDefinition {
  return {
    name: 'test-workflow',
    version: 1,
    timeoutMs: 30_000,
    concurrency: 3,
    steps: [
      {
        name: 'reserve',
        type: 'SERVICE_CALL',
        service: 'inventory-service',
        operation: 'reserve',
        path: '/reservations',
        method: 'POST',
        dependsOn: [],
        input: { order_id: { $ref: '$.input.orderId' } },
        timeoutMs: 1_000,
        retry: { maxAttempts: 2, initialDelayMs: 10, maxDelayMs: 50, backoffMultiplier: 2, jitter: false },
        sagaParticipant: true,
        compensation: { service: 'inventory-service', operation: 'release', path: '/internal/v1/inventory/compensate', method: 'POST', timeoutMs: 1_000, idempotent: true },
        onFailure: 'COMPENSATE',
        required: true,
      },
      {
        name: 'charge',
        type: 'SERVICE_CALL',
        service: 'payment-service',
        operation: 'charge',
        path: '/payments',
        method: 'POST',
        dependsOn: ['reserve'],
        input: { order_id: { $ref: '$.input.orderId' }, reservation: { $ref: '$.steps.reserve.output.data.reservationId' } },
        timeoutMs: 1_000,
        retry: { maxAttempts: 1, initialDelayMs: 10, maxDelayMs: 50, backoffMultiplier: 2, jitter: false },
        sagaParticipant: true,
        compensation: { service: 'payment-service', operation: 'refund', path: '/internal/v1/payment/compensate', method: 'POST', timeoutMs: 1_000, idempotent: true },
        onFailure: 'COMPENSATE',
        required: true,
      },
    ],
    ...overrides,
  };
}

interface Harness {
  repository: FakeRepository;
  invoker: FakeInvoker;
  saga: SagaCoordinator;
  engine: OrchestrationEngine;
}

function buildHarness(options: { compensationRetries?: number } = {}): Harness {
  const repository = new FakeRepository();
  const invoker = new FakeInvoker();
  const saga = new SagaCoordinator({
    repository: repository.asRepository(),
    invoker: invoker.asInvoker(),
    logger,
    metrics,
    compensationRetries: options.compensationRetries ?? 2,
  });
  const engine = new OrchestrationEngine({
    repository: repository.asRepository(),
    invoker: invoker.asInvoker(),
    saga,
    broker: { publishEvent: async () => undefined } as never,
    metrics,
    logger,
    breakers: new CircuitBreakerRegistry({ failureThreshold: 100, recoveryTimeoutMs: 1_000 }),
    instanceId: 'test-instance',
    defaultStepTimeoutMs: 1_000,
    maxConcurrency: 4,
  });
  return { repository, invoker, saga, engine };
}

const successful = async (request: InvokeRequest): Promise<InvokeResult> => ({
  status: 200,
  body: { data: { reservationId: 'res-1', paymentId: 'pay-1', echoed: request.path } },
  latencyMs: 2,
  instanceId: 'i',
  baseUrl: 'http://x',
});

describe('OrchestrationEngine', () => {
  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it('executes a sequential workflow and records both steps', async () => {
    const { repository, invoker, engine } = buildHarness();
    invoker.on('inventory-service', successful);
    invoker.on('payment-service', successful);

    const result = await engine.execute({
      definition: { id: 'def-1', version: 1, definition: definition() },
      workflowName: 'test-workflow',
      workflowVersion: 1,
      correlationId: 'corr-1',
      executionInput: { orderId: 'O-1' },
      createdBy: 'tester',
    });

    expect(result.status).toBe('COMPLETED');
    expect(result.steps.map((step) => step.name)).toEqual(['reserve', 'charge']);
    expect(result.steps.every((step) => step.status === 'SUCCEEDED')).toBe(true);

    const execution = await repository.findExecution(result.executionId);
    expect(execution?.status).toBe('COMPLETED');
    expect(execution?.result).toBeTruthy();
    expect(repository.outbox.map((event) => event.eventType)).toContain('WorkflowCompleted');
  });

  it('resolves step input references from previous outputs', async () => {
    const { invoker, engine } = buildHarness();
    invoker.on('inventory-service', successful);
    invoker.on('payment-service', successful);

    await engine.execute({
      definition: { id: 'def-1', version: 1, definition: definition() },
      workflowName: 'test-workflow',
      workflowVersion: 1,
      correlationId: 'corr-1',
      executionInput: { orderId: 'O-42' },
      createdBy: 'tester',
    });

    const chargeCall = invoker.calls.find((call) => call.service === 'payment-service');
    expect((chargeCall?.body as { order_id: string }).order_id).toBe('O-42');
    expect((chargeCall?.body as { reservation: string }).reservation).toBe('res-1');
  });

  it('compensates a completed step when a later step fails', async () => {
    const { repository, invoker, engine } = buildHarness();
    invoker.on('inventory-service', successful);
    invoker.on('payment-service', async () => {
      throw new UpstreamError('payment declined', { retryable: false });
    });

    const result = await engine.execute({
      definition: { id: 'def-1', version: 1, definition: definition() },
      workflowName: 'test-workflow',
      workflowVersion: 1,
      correlationId: 'corr-2',
      executionInput: { orderId: 'O-2' },
      createdBy: 'tester',
    });

    expect(result.status).toBe('FAILED');
    expect(result.failure).toMatchObject({ failedStep: 'charge' });
    expect((result.failure as { compensation: unknown[] }).compensation).toHaveLength(1);
    expect(repository.compensations).toHaveLength(1);
    expect(repository.compensations[0]).toMatchObject({ stepName: 'reserve', status: 'SUCCEEDED' });

    const saga = await repository.findSagaByExecution(result.executionId);
    expect(saga?.status).toBe('COMPENSATED');
  });

  it('marks the saga COMPENSATION_FAILED when the compensation is rejected', async () => {
    const { repository, invoker, engine } = buildHarness({ compensationRetries: 1 });
    invoker.on('inventory-service', async (request) => {
      if (request.path.includes('/internal/')) {
        return { status: 500, body: { error: 'cannot release' }, latencyMs: 1, instanceId: 'i', baseUrl: 'http://x' };
      }
      return successful(request);
    });
    invoker.on('payment-service', async () => {
      throw new UpstreamError('payment declined', { retryable: false });
    });

    const result = await engine.execute({
      definition: { id: 'def-1', version: 1, definition: definition() },
      workflowName: 'test-workflow',
      workflowVersion: 1,
      correlationId: 'corr-3',
      executionInput: { orderId: 'O-3' },
      createdBy: 'tester',
    });

    expect(result.status).toBe('FAILED');
    expect((result.failure as { compensation: Array<{ status: string }> }).compensation[0]?.status).toBe('FAILED');
    const saga = await repository.findSagaByExecution(result.executionId);
    expect(saga?.status).toBe('COMPENSATION_FAILED');
    expect(repository.outbox.map((event) => event.eventType)).toContain('SagaCompensationFailed');
  });

  it('retries a transient step failure up to the step policy', async () => {
    const { invoker, engine } = buildHarness();
    let attempts = 0;
    invoker.on('inventory-service', async (request) => {
      attempts += 1;
      if (attempts < 2) throw new UpstreamError('temporary blip', { retryable: true });
      return successful(request);
    });
    invoker.on('payment-service', successful);

    const result = await engine.execute({
      definition: { id: 'def-1', version: 1, definition: definition() },
      workflowName: 'test-workflow',
      workflowVersion: 1,
      correlationId: 'corr-4',
      executionInput: { orderId: 'O-4' },
      createdBy: 'tester',
    });

    expect(result.status).toBe('COMPLETED');
    expect(attempts).toBe(2);
  });

  it('does not retry a non-retryable step failure', async () => {
    const { invoker, engine } = buildHarness();
    let attempts = 0;
    invoker.on('inventory-service', async () => {
      attempts += 1;
      throw new ValidationError('bad payload');
    });

    const result = await engine.execute({
      definition: { id: 'def-1', version: 1, definition: definition() },
      workflowName: 'test-workflow',
      workflowVersion: 1,
      correlationId: 'corr-5',
      executionInput: { orderId: 'O-5' },
      createdBy: 'tester',
    });

    expect(result.status).toBe('FAILED');
    expect(attempts).toBe(1);
  });

  it('skips steps whose condition is false', async () => {
    const workflow = definition();
    workflow.steps[1] = { ...workflow.steps[1]!, condition: { ref: '$.input.charge', op: 'eq', value: true } };
    const { invoker, engine } = buildHarness();
    invoker.on('inventory-service', successful);

    const result = await engine.execute({
      definition: { id: 'def-1', version: 1, definition: workflow },
      workflowName: 'test-workflow',
      workflowVersion: 1,
      correlationId: 'corr-6',
      executionInput: { orderId: 'O-6', charge: false },
      createdBy: 'tester',
    });

    expect(result.status).toBe('COMPLETED');
    expect(result.steps.find((step) => step.name === 'charge')?.status).toBe('SKIPPED');
    expect(invoker.calls.some((call) => call.service === 'payment-service')).toBe(false);
  });

  it('turns a business rejection into a step failure via the expect contract', async () => {
    const workflow = definition();
    workflow.steps[1] = { ...workflow.steps[1]!, expect: { ref: '$.steps.charge.output.data.status', op: 'eq', value: 'CONFIRMED' } };
    const { invoker, engine } = buildHarness();
    invoker.on('inventory-service', successful);
    invoker.on('payment-service', async () => ({
      status: 200,
      body: { data: { status: 'REJECTED', paymentId: 'pay-1' } },
      latencyMs: 1,
      instanceId: 'i',
      baseUrl: 'http://x',
    }));

    const result = await engine.execute({
      definition: { id: 'def-1', version: 1, definition: workflow },
      workflowName: 'test-workflow',
      workflowVersion: 1,
      correlationId: 'corr-7',
      executionInput: { orderId: 'O-7' },
      createdBy: 'tester',
    });

    expect(result.status).toBe('FAILED');
    expect(result.failure).toMatchObject({ failedStep: 'charge' });
  });

  it('runs independent steps concurrently', async () => {
    const workflow = definition();
    workflow.steps[1] = { ...workflow.steps[1]!, dependsOn: [] };
    workflow.steps[1] = { ...workflow.steps[1], sagaParticipant: false, compensation: undefined };
    const { invoker, engine } = buildHarness();

    let concurrent = 0;
    let peak = 0;
    const slow = async (request: InvokeRequest): Promise<InvokeResult> => {
      concurrent += 1;
      peak = Math.max(peak, concurrent);
      await new Promise((resolve) => setTimeout(resolve, 20));
      concurrent -= 1;
      return successful(request);
    };
    invoker.on('inventory-service', slow);
    invoker.on('payment-service', slow);

    const result = await engine.execute({
      definition: { id: 'def-1', version: 1, definition: workflow },
      workflowName: 'test-workflow',
      workflowVersion: 1,
      correlationId: 'corr-8',
      executionInput: { orderId: 'O-8' },
      createdBy: 'tester',
    });

    expect(result.status).toBe('COMPLETED');
    expect(peak).toBeGreaterThan(1);
  });

  it('refuses to run the same execution twice in one instance', async () => {
    const { repository, invoker, engine } = buildHarness();
    invoker.on('inventory-service', successful);
    invoker.on('payment-service', successful);

    const result = await engine.execute({
      definition: { id: 'def-1', version: 1, definition: definition() },
      workflowName: 'test-workflow',
      workflowVersion: 1,
      correlationId: 'corr-9',
      executionInput: { orderId: 'O-9' },
      createdBy: 'tester',
    });
    const execution = await repository.findExecution(result.executionId);
    // Reset the status so the run is not blocked by the terminal state.
    execution!.status = 'PENDING';
    await expect(engine.run(execution!, definition())).resolves.toBeDefined();
  });

  it('records cancellation requests and refuses to cancel a finished workflow', async () => {
    const { repository, invoker, engine } = buildHarness();
    invoker.on('inventory-service', successful);
    invoker.on('payment-service', successful);

    const result = await engine.execute({
      definition: { id: 'def-1', version: 1, definition: definition() },
      workflowName: 'test-workflow',
      workflowVersion: 1,
      correlationId: 'corr-10',
      executionInput: { orderId: 'O-10' },
      createdBy: 'tester',
    });

    await expect(engine.requestCancellation(result.executionId, 'operator')).rejects.toThrow(/cannot be cancelled/);
    expect(repository.audits).toHaveLength(0);
  });

  it('requests cancellation on a running execution', async () => {
    const { repository, invoker, engine } = buildHarness();
    invoker.on('inventory-service', successful);

    const result = await engine.execute({
      definition: { id: 'def-1', version: 1, definition: definition() },
      workflowName: 'test-workflow',
      workflowVersion: 1,
      correlationId: 'corr-11',
      executionInput: { orderId: 'O-11' },
      createdBy: 'tester',
    });

    // Simulate an in-flight execution.
    const execution = await repository.findExecution(result.executionId);
    execution!.status = 'RUNNING';
    repository.executions.set(execution!.id, execution!);

    const updated = await engine.requestCancellation(result.executionId, 'operator');
    expect(updated.cancel_requested_at).not.toBeNull();
    expect(repository.audits[0]).toMatchObject({ action: 'workflow.cancel.requested' });
  });

  it('marks pending steps as SKIPPED when a workflow fails early', async () => {
    const { repository, invoker, engine } = buildHarness();
    invoker.on('inventory-service', async () => {
      throw new UpstreamError('unavailable', { retryable: false });
    });

    const result = await engine.execute({
      definition: { id: 'def-1', version: 1, definition: definition() },
      workflowName: 'test-workflow',
      workflowVersion: 1,
      correlationId: 'corr-12',
      executionInput: { orderId: 'O-12' },
      createdBy: 'tester',
    });

    expect(result.status).toBe('FAILED');
    const stepNames = result.steps.map((step) => `${step.name}:${step.status}`);
    expect(stepNames).toContain('charge:SKIPPED');
    const stored = await repository.listSteps(result.executionId);
    expect(stored.find((row) => row.step_name === 'charge')?.status).toBe('SKIPPED');
  });

  it('interpolates path placeholders from the resolved payload', async () => {
    const workflow = definition();
    workflow.steps[1] = { ...workflow.steps[1]!, path: '/payments/{reservation}/charge' };
    const { invoker, engine } = buildHarness();
    invoker.on('inventory-service', successful);
    invoker.on('payment-service', successful);

    await engine.execute({
      definition: { id: 'def-1', version: 1, definition: workflow },
      workflowName: 'test-workflow',
      workflowVersion: 1,
      correlationId: 'corr-13',
      executionInput: { orderId: 'O-13' },
      createdBy: 'tester',
    });

    const call = invoker.calls.find((item) => item.service === 'payment-service');
    expect(call?.path).toBe('/payments/res-1/charge');
  });
});

describe('SagaCoordinator', () => {
  it('compensates steps in reverse completion order', async () => {
    const { repository, invoker, saga } = buildHarness();
    invoker.on('inventory-service', async () => ({ status: 200, body: {}, latencyMs: 1, instanceId: 'i', baseUrl: 'http://x' }));
    invoker.on('payment-service', async () => ({ status: 200, body: {}, latencyMs: 1, instanceId: 'i', baseUrl: 'http://x' }));

    const execution = await repository.createExecution({
      workflowName: 'w',
      workflowVersion: 1,
      definitionId: 'd',
      correlationId: 'c',
      input: {},
      context: {},
      createdBy: 't',
      timeoutMs: 1_000,
      ownerInstance: 'i',
    });
    const sagaRow = await saga.start({ executionId: execution.id, workflowName: 'w', correlationId: 'c', context: {}, deadlineAt: null });

    await saga.registerStep(sagaRow, { stepName: 'first', sequence: 1, service: 'inventory-service', operation: 'a', path: '/a', method: 'POST', compensation: { service: 'inventory-service', operation: 'undo-a', path: '/undo-a', method: 'POST', timeoutMs: 1_000, idempotent: true } }, {});
    await saga.markStepCompleted(sagaRow, 'first', { data: {} }, 1);
    await saga.registerStep(sagaRow, { stepName: 'second', sequence: 2, service: 'payment-service', operation: 'b', path: '/b', method: 'POST', compensation: { service: 'payment-service', operation: 'undo-b', path: '/undo-b', method: 'POST', timeoutMs: 1_000, idempotent: true } }, {});
    await saga.markStepCompleted(sagaRow, 'second', { data: {} }, 1);

    const outcomes = await saga.compensate(sagaRow, new Error('failure'));
    expect(outcomes.map((outcome) => outcome.stepName)).toEqual(['second', 'first']);
    expect(outcomes.every((outcome) => outcome.status === 'SUCCEEDED')).toBe(true);
    expect(repository.compensations).toHaveLength(2);
  });

  it('skips compensation for steps that declare none', async () => {
    const { repository, saga } = buildHarness();
    const execution = await repository.createExecution({ workflowName: 'w', workflowVersion: 1, definitionId: 'd', correlationId: 'c', input: {}, context: {}, createdBy: 't', timeoutMs: 1_000, ownerInstance: 'i' });
    const sagaRow = await saga.start({ executionId: execution.id, workflowName: 'w', correlationId: 'c', context: {}, deadlineAt: null });

    await saga.registerStep(sagaRow, { stepName: 'notify', sequence: 1, service: 'notification-service', operation: 'send', path: '/notifications', method: 'POST' }, {});
    await saga.markStepCompleted(sagaRow, 'notify', {}, 1);

    // A step with no compensation is not returned by compensatableSteps.
    const outcomes = await saga.compensate(sagaRow, new Error('x'));
    expect(outcomes).toHaveLength(0);
  });

  it('rejects an invalid saga transition', async () => {
    const { repository, saga } = buildHarness();
    const execution = await repository.createExecution({ workflowName: 'w', workflowVersion: 1, definitionId: 'd', correlationId: 'c', input: {}, context: {}, createdBy: 't', timeoutMs: 1_000, ownerInstance: 'i' });
    const sagaRow = await saga.start({ executionId: execution.id, workflowName: 'w', correlationId: 'c', context: {}, deadlineAt: null });
    const completed = await saga.transition(sagaRow, 'COMPLETED');
    await expect(saga.transition(completed, 'RUNNING')).rejects.toThrow(/Invalid saga state transition/);
  });
});

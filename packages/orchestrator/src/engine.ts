/**
 * Orchestration engine.
 *
 * Execution model
 * ---------------
 * 1. A definition is validated and pinned to an execution (immutable).
 * 2. Steps are materialised as rows in PENDING state.
 * 3. The engine walks the topological layers. Steps in the same layer whose
 *    dependencies succeeded run concurrently (bounded by `concurrency`).
 * 4. Each step result is persisted BEFORE the next layer starts, so a crash
 *    leaves a resumable record rather than lost work.
 * 5. On failure, the failure policy decides: COMPENSATE (saga), FAIL,
 *    CONTINUE or SKIP_REMAINING.
 * 6. Every state change is a compare-and-swap; the events that describe the
 *    change are written to the outbox in the same transaction.
 *
 * The engine never relies on RabbitMQ for correctness: messages are a
 * notification mechanism, the PostgreSQL rows are the truth.
 */
import type { Logger } from 'pino';
import {
  ConflictError,
  NotFoundError,
  TimeoutError,
  UpstreamError,
  type CircuitBreakerRegistry,
  type Metrics,
} from '@orbit/core';
import type { Broker } from '@orbit/core';
import {
  ROUTING_KEYS,
  TOPOLOGY,
  createEvent,
  type EventEnvelope,
} from '@orbit/core';
import type { OrchestratorRepository, SagaExecutionRow, WorkflowExecutionRow } from './repository.js';
import {
  assertTransition,
  canCancel,
  isTerminal,
  type WorkflowState,
} from './state-machine.js';
import {
  buildStepInput,
  evaluateCondition,
  resolveReferencePath,
  type ExecutionScope,
  type StepDefinition,
  type WorkflowDefinition,
} from './workflow-definition.js';
import type { ServiceInvoker } from './invoker.js';
import type { SagaCoordinator, SagaStepPlan } from './saga.js';

export interface EngineDeps {
  repository: OrchestratorRepository;
  invoker: ServiceInvoker;
  saga: SagaCoordinator;
  broker: Broker;
  metrics: Metrics;
  logger: Logger;
  breakers: CircuitBreakerRegistry;
  instanceId: string;
  defaultStepTimeoutMs: number;
  maxConcurrency: number;
}

export interface StepOutcome {
  name: string;
  status: 'SUCCEEDED' | 'FAILED' | 'SKIPPED' | 'CANCELLED';
  output?: unknown;
  error?: unknown;
  durationMs: number;
  attempts: number;
}

export interface ExecutionResult {
  executionId: string;
  status: WorkflowState;
  steps: StepOutcome[];
  failure?: unknown;
  durationMs: number;
}

export class OrchestrationEngine {
  private readonly deps: EngineDeps;
  private readonly running = new Set<string>();

  public constructor(deps: EngineDeps) {
    this.deps = deps;
  }

  /** Creates and immediately executes a workflow. */
  public async execute(input: {
    definition: { id: string; version: number; definition: WorkflowDefinition };
    workflowName: string;
    workflowVersion: number;
    correlationId: string;
    executionInput: Record<string, unknown>;
    executionContext?: Record<string, unknown>;
    idempotencyKey?: string | undefined;
    createdBy: string;
  }): Promise<ExecutionResult> {
    const definition = input.definition.definition;

    const execution = await this.deps.repository.createExecution({
      workflowName: input.workflowName,
      workflowVersion: input.workflowVersion,
      definitionId: input.definition.id,
      correlationId: input.correlationId,
      idempotencyKey: input.idempotencyKey,
      input: input.executionInput,
      context: input.executionContext ?? {},
      createdBy: input.createdBy,
      timeoutMs: definition.timeoutMs,
      ownerInstance: this.deps.instanceId,
    });

    return this.run(execution, definition);
  }

  /** Runs an already-persisted execution (used by recovery and by the executor). */
  public async run(execution: WorkflowExecutionRow, definition: WorkflowDefinition): Promise<ExecutionResult> {
    const startedAt = Date.now();
    if (this.running.has(execution.id)) {
      throw new ConflictError('Execution is already running in this instance', 'EXECUTION_IN_PROGRESS');
    }
    this.running.add(execution.id);

    let current = execution;
    const outcomes: StepOutcome[] = [];

    try {
      // --- CREATED -> PENDING -> RUNNING -----------------------------------
      const updated = await this.deps.repository.updateExecutionStatus({
        id: current.id,
        expectedVersion: current.version_lock,
        status: 'PENDING',
        markStarted: true,
      });
      if (!updated) throw new ConflictError('Execution was modified by another instance', 'EXECUTION_CAS_CONFLICT');
      current = updated;

      const started = await this.deps.repository.updateExecutionStatus({
        id: current.id,
        expectedVersion: current.version_lock,
        status: 'RUNNING',
      });
      if (!started) throw new ConflictError('Execution was modified by another instance', 'EXECUTION_CAS_CONFLICT');
      current = started;

      await this.persistEvent(createEvent(
        'WorkflowStarted',
        { executionId: current.id, workflow: current.workflow_name, version: current.workflow_version, input: current.input },
        { correlationId: current.correlation_id, producer: 'orchestrator' },
      ), TOPOLOGY.eventsExchange, ROUTING_KEYS.workflowStarted);

      // Materialise steps so progress is visible and resumable.
      const order = this.materialiseSteps(current, definition).then((rows) => rows);
      const stepRows = await order;
      const sequenceByName = new Map(stepRows.map((row) => [row.step_name, row.sequence]));

      // --- Saga bootstrap (only when at least one participant compensates) --
      const sagaPlanned = definition.steps.some((step) => step.sagaParticipant && step.compensation);
      let saga: SagaExecutionRow | undefined;
      if (sagaPlanned) {
        saga = await this.deps.saga.start({
          executionId: current.id,
          workflowName: current.workflow_name,
          correlationId: current.correlation_id,
          context: current.input,
          deadlineAt: current.deadline_at,
        });
        await this.deps.repository.setSagaReference(current.id, saga.id);
        await this.persistEvent(createEvent(
          'SagaStarted',
          { sagaId: saga.id, executionId: current.id, workflow: current.workflow_name },
          { correlationId: current.correlation_id, producer: 'orchestrator' },
        ), TOPOLOGY.eventsExchange, ROUTING_KEYS.sagaStarted);
      }

      const scope: ExecutionScope = {
        input: current.input,
        context: current.context,
        steps: {},
      };

      // --- Step execution by dependency layer ------------------------------
      const layers = this.layersOf(definition);
      let failure: unknown;
      let failedStep: string | undefined;
      let cancelled = false;

      for (const layer of layers) {
        if (cancelled) break;
        const pending = layer.filter((name) => scope.steps[name]?.status === 'SUCCEEDED' || scope.steps[name] === undefined);
        const runnable = pending.filter((name) => this.dependenciesSatisfied(definition, name, scope));

        const results = await this.runLayer(runnable, definition, current, scope, saga, sequenceByName);
        outcomes.push(...results);

        for (const result of results) {
          if (result.status === 'FAILED') {
            const step = definition.steps.find((candidate) => candidate.name === result.name);
            const policy = step?.onFailure ?? 'COMPENSATE';
            if (policy === 'CONTINUE' && step && !step.required) {
              this.deps.logger.warn(
                { event: 'workflow.step.continued', execution_id: current.id, step: result.name },
                'optional step failed; continuing',
              );
              continue;
            }
            failure = result.error;
            failedStep = result.name;
            if (policy === 'SKIP_REMAINING' || policy === 'FAIL') {
              this.markRemainingSkipped(definition, scope, result.name);
            }
            break;
          }
          if (result.status === 'CANCELLED') {
            cancelled = true;
            break;
          }
        }

        if (failure !== undefined) break;

        // Cooperative cancellation check between layers.
        const latest = await this.deps.repository.findExecution(current.id);
        if (latest?.cancel_requested_at) {
          cancelled = true;
          current = latest;
          break;
        }
        if (latest && latest.deadline_at && latest.deadline_at.getTime() < Date.now()) {
          failure = { code: 'WORKFLOW_TIMEOUT', message: 'Workflow deadline exceeded' };
          break;
        }
      }

      // --- Terminal transitions --------------------------------------------
      if (cancelled) {
        return await this.finishCancelled(current, definition, outcomes, startedAt);
      }

      if (failure !== undefined) {
        return await this.finishFailed(current, definition, saga, outcomes, failure, failedStep, startedAt);
      }

      return await this.finishCompleted(current, saga, outcomes, startedAt);
    } catch (error) {
      this.deps.logger.error(
        { event: 'workflow.execution.error', execution_id: execution.id, err: error },
        'workflow execution aborted by an unexpected error',
      );
      try {
        const latest = await this.deps.repository.findExecution(execution.id);
        if (latest && !isTerminal(latest.status)) {
          await this.deps.repository.updateExecutionStatus({
            id: latest.id,
            expectedVersion: latest.version_lock,
            status: 'FAILED',
            failure: { code: 'ENGINE_ERROR', message: error instanceof Error ? error.message : 'unknown error' },
            markCompleted: true,
          });
          await this.persistEvent(createEvent(
            'WorkflowFailed',
            { executionId: latest.id, workflow: latest.workflow_name, failure: { code: 'ENGINE_ERROR' } },
            { correlationId: latest.correlation_id, producer: 'orchestrator' },
          ), TOPOLOGY.eventsExchange, ROUTING_KEYS.workflowFailed);
        }
      } catch (secondary) {
        this.deps.logger.error({ event: 'workflow.execution.cleanup_failed', err: secondary }, 'failed to mark execution as failed');
      }
      return {
        executionId: execution.id,
        status: 'FAILED',
        steps: outcomes,
        failure: { code: 'ENGINE_ERROR', message: error instanceof Error ? error.message : 'unknown error' },
        durationMs: Date.now() - startedAt,
      };
    } finally {
      this.running.delete(execution.id);
    }
  }

  // -------------------------------------------------------------------------
  // Step execution
  // -------------------------------------------------------------------------

  private async materialiseSteps(execution: WorkflowExecutionRow, definition: WorkflowDefinition): Promise<Awaited<ReturnType<OrchestratorRepository['upsertStep']>>[]> {
    const rows = [];
    let sequence = 0;
    for (const step of definition.steps) {
      sequence += 1;
      rows.push(
        await this.deps.repository.upsertStep({
          executionId: execution.id,
          stepName: step.name,
          stepType: step.type,
          serviceName: step.service,
          operation: step.operation,
          sequence,
          maxAttempts: step.retry.maxAttempts,
          input: (step.input ?? {}) as Record<string, unknown>,
          dependencyNames: step.dependsOn,
          compensation: step.compensation,
        }),
      );
    }
    return rows;
  }

  private layersOf(definition: WorkflowDefinition): string[][] {
    const depth = new Map<string, number>();
    const remaining = new Map(definition.steps.map((step) => [step.name, new Set(step.dependsOn)]));

    let guard = 0;
    while (remaining.size > 0) {
      guard += 1;
      if (guard > definition.steps.length + 1) throw new Error('cycle detected while layering workflow');
      const ready: string[] = [];
      for (const [name, deps] of remaining) {
        let satisfied = true;
        for (const dependency of deps) if (remaining.has(dependency)) satisfied = false;
        if (satisfied) ready.push(name);
      }
      if (ready.length === 0) throw new Error('cycle detected while layering workflow');
      const level = ready.reduce((max, name) => Math.max(max, ...definition.steps.find((step) => step.name === name)!.dependsOn.map((dependency) => depth.get(dependency) ?? 0)), 0);
      for (const name of ready) {
        depth.set(name, level + 1);
        remaining.delete(name);
      }
    }

    const layers: string[][] = [];
    const ordered = [...depth.entries()].sort((left, right) => (left[1] === right[1] ? left[0].localeCompare(right[0]) : left[1] - right[1]));
    for (const [name, level] of ordered) {
      const index = level - 1;
      while (layers.length <= index) layers.push([]);
      (layers[index] as string[]).push(name);
    }
    return layers.map((layer) => layer.sort());
  }

  private dependenciesSatisfied(definition: WorkflowDefinition, stepName: string, scope: ExecutionScope): boolean {
    const step = definition.steps.find((candidate) => candidate.name === stepName);
    if (!step) return false;
    return step.dependsOn.every((dependency) => scope.steps[dependency]?.status === 'SUCCEEDED' || scope.steps[dependency]?.status === 'SKIPPED');
  }

  private async runLayer(
    names: string[],
    definition: WorkflowDefinition,
    execution: WorkflowExecutionRow,
    scope: ExecutionScope,
    saga: SagaExecutionRow | undefined,
    sequenceByName: Map<string, number>,
  ): Promise<StepOutcome[]> {
    const concurrency = Math.min(definition.concurrency, this.deps.maxConcurrency, Math.max(1, names.length));
    const results: StepOutcome[] = [];
    const queue = [...names];

    const workers = Array.from({ length: concurrency }, async () => {
      while (queue.length > 0) {
        const name = queue.shift();
        if (!name) return;
        const step = definition.steps.find((candidate) => candidate.name === name);
        if (!step) continue;
        const outcome = await this.runStep(step, execution, scope, saga, sequenceByName.get(name) ?? 0);
        scope.steps[step.name] = { output: outcome.output ?? null, status: outcome.status };
        results.push(outcome);
      }
    });

    await Promise.all(workers);
    return results.sort((a, b) => a.name.localeCompare(b.name));
  }

  private async runStep(
    step: StepDefinition,
    execution: WorkflowExecutionRow,
    scope: ExecutionScope,
    saga: SagaExecutionRow | undefined,
    sequence: number,
  ): Promise<StepOutcome> {
    const startedAt = Date.now();

    // Conditional execution
    if (step.condition && !evaluateCondition(scope, step.condition)) {
      await this.deps.repository.updateStep({ executionId: execution.id, stepName: step.name, status: 'SKIPPED' });
      this.deps.logger.info({ event: 'workflow.step.skipped', execution_id: execution.id, step: step.name }, 'condition evaluated false');
      return { name: step.name, status: 'SKIPPED', durationMs: Date.now() - startedAt, attempts: 0 };
    }

    if (step.type === 'NOOP' || step.type === 'CONDITION') {
      await this.deps.repository.updateStep({ executionId: execution.id, stepName: step.name, status: 'SUCCEEDED', durationMs: Date.now() - startedAt });
      return { name: step.name, status: 'SUCCEEDED', output: null, durationMs: Date.now() - startedAt, attempts: 0 };
    }

    const payload = buildStepInput(scope, step.input);
    const timeoutMs = step.timeoutMs ?? this.deps.defaultStepTimeoutMs;

    const plan: SagaStepPlan | undefined =
      saga && step.sagaParticipant && step.compensation
        ? {
            stepName: step.name,
            sequence,
            service: step.service as string,
            operation: step.operation as string,
            path: step.path as string,
            method: step.method,
            compensation: step.compensation,
          }
        : undefined;

    if (plan && saga) {
      await this.deps.saga.registerStep(saga, plan, payload);
      await this.deps.saga.markStepRunning(saga, step.name);
    }

    await this.deps.repository.updateStep({ executionId: execution.id, stepName: step.name, status: 'RUNNING', markStarted: true });

    let lastError: unknown;
    const maxAttempts = Math.max(1, step.retry.maxAttempts);

    for (let attempt = 1; attempt <= maxAttempts; attempt += 1) {
      await this.deps.repository.updateStep({ executionId: execution.id, stepName: step.name, status: 'RUNNING', attempt });
      const attemptStartedAt = Date.now();

      try {
        const result = await this.deps.invoker.invoke({
          service: step.service as string,
          method: step.method,
          path: this.interpolatePath(step.path as string, payload),
          body: step.method === 'GET' ? undefined : payload,
          timeoutMs,
          correlationId: execution.correlation_id,
          // A saga participant is idempotent by contract, so retrying is safe.
          idempotencyKey: `exec:${execution.id}:${step.name}`,
        });

        if (result.status >= 400) {
          // 4xx is a business rejection: not retryable.
          const error = {
            code: 'STEP_REJECTED',
            status: result.status,
            message: `Service "${step.service}" rejected the operation with HTTP ${result.status}`,
            body: result.body,
            retryable: result.status === 429 || result.status === 408,
          };
          if (!error.retryable) throw new UpstreamError(error.message, { service: step.service, status: result.status, body: result.body, retryable: false });
          lastError = error;
          throw new UpstreamError(error.message, { service: step.service, status: result.status, body: result.body });
        }

        // Business post-condition: a 2xx response may still represent a
        // rejection. Evaluate `expect` against the step output and fail the step
        // (triggering compensation) when the contract is not satisfied.
        if (step.expect) {
          scope.steps[step.name] = { output: result.body, status: 'SUCCEEDED' };
          if (!evaluateCondition(scope, step.expect)) {
            throw new UpstreamError(`Service "${step.service}" rejected the operation (business rule)`, {
              service: step.service,
              status: result.status,
              body: result.body,
              retryable: false,
              code: 'BUSINESS_REJECTED',
            });
          }
        }

        await this.deps.repository.updateStep({
          executionId: execution.id,
          stepName: step.name,
          status: 'SUCCEEDED',
          output: result.body,
          durationMs: Date.now() - startedAt,
          attempt,
        });
        if (saga && plan) await this.deps.saga.markStepCompleted(saga, step.name, result.body, Date.now() - startedAt);

        return { name: step.name, status: 'SUCCEEDED', output: result.body, durationMs: Date.now() - startedAt, attempts: attempt };
      } catch (error) {
        lastError = error;
        const retryable = (error as { retryable?: boolean }).retryable !== false;
        const attemptDuration = Date.now() - attemptStartedAt;
        this.deps.logger.warn(
          {
            event: 'workflow.step.failed_attempt',
            execution_id: execution.id,
            step: step.name,
            attempt,
            max_attempts: maxAttempts,
            retryable,
            duration_ms: attemptDuration,
            error: error instanceof Error ? error.message.slice(0, 240) : 'unknown error',
            error_code: (error as { code?: string }).code,
          },
          'step attempt failed',
        );
        if (!retryable || attempt === maxAttempts) break;
        await new Promise((resolve) => setTimeout(resolve, computeBackoff(attempt, step)));
      }
    }

    await this.deps.repository.updateStep({ executionId: execution.id, stepName: step.name, status: 'FAILED', error: lastError, durationMs: Date.now() - startedAt });
    if (saga && plan) await this.deps.saga.markStepFailed(saga, step.name, lastError, Date.now() - startedAt);

    this.deps.logger.error(
      { event: 'workflow.step.failed', execution_id: execution.id, step: step.name, service: step.service, error: lastError instanceof Error ? lastError.message.slice(0, 240) : 'unknown' },
      'step failed',
    );

    return { name: step.name, status: 'FAILED', error: lastError, durationMs: Date.now() - startedAt, attempts: maxAttempts };
  }

  /** Substitutes `{name}` placeholders in a step path from the resolved payload. */
  private interpolatePath(path: string, payload: Record<string, unknown>): string {
    return path.replace(/\{([a-zA-Z0-9_]+)\}/g, (_match, key: string) => {
      const value = payload[key];
      if (value === undefined || value === null) return '';
      if (typeof value === 'string') return encodeURIComponent(value);
      if (typeof value === 'number' || typeof value === 'boolean') return encodeURIComponent(String(value));
      return encodeURIComponent(JSON.stringify(value));
    });
  }

  private markRemainingSkipped(definition: WorkflowDefinition, scope: ExecutionScope, failedStep: string): void {
    for (const step of definition.steps) {
      if (step.name === failedStep) continue;
      if (scope.steps[step.name] === undefined) scope.steps[step.name] = { output: null, status: 'SKIPPED' };
      else if (scope.steps[step.name]?.status === 'CANCELLED') scope.steps[step.name] = { output: null, status: 'SKIPPED' };
    }
  }

  // -------------------------------------------------------------------------
  // Terminal handling
  // -------------------------------------------------------------------------

  private async finishCompleted(
    execution: WorkflowExecutionRow,
    saga: SagaExecutionRow | undefined,
    outcomes: StepOutcome[],
    startedAt: number,
  ): Promise<ExecutionResult> {
    const outputs = Object.fromEntries(outcomes.filter((outcome) => outcome.status === 'SUCCEEDED').map((outcome) => [outcome.name, outcome.output]));
    const latest = await this.deps.repository.findExecution(execution.id);
    const currentVersion = latest?.version_lock ?? execution.version_lock;

    const completedAt = Date.now();
    await this.deps.repository.updateExecutionStatus({
      id: execution.id,
      expectedVersion: currentVersion,
      status: 'COMPLETED',
      result: { steps: outputs },
      markCompleted: true,
    });

    if (saga) {
      // `compensation_status` only accepts the compensation lifecycle values;
      // a successful forward saga has no compensation, so it stays NULL.
      const finished = await this.deps.saga.transition(saga, 'COMPLETED');
      await this.persistEvent(createEvent(
        'SagaCompleted',
        { sagaId: finished.id, executionId: execution.id, workflow: execution.workflow_name },
        { correlationId: execution.correlation_id, producer: 'orchestrator' },
      ), TOPOLOGY.eventsExchange, ROUTING_KEYS.sagaCompleted);
    }

    const durationMs = completedAt - startedAt;
    this.deps.metrics.workflowExecutionsTotal.inc({ workflow: execution.workflow_name, status: 'COMPLETED' });
    this.deps.metrics.workflowExecutionDuration.observe({ workflow: execution.workflow_name, status: 'COMPLETED' }, durationMs / 1000);

    await this.persistEvent(createEvent(
      'WorkflowCompleted',
      { executionId: execution.id, workflow: execution.workflow_name, version: execution.workflow_version, result: outputs },
      { correlationId: execution.correlation_id, producer: 'orchestrator' },
    ), TOPOLOGY.eventsExchange, ROUTING_KEYS.workflowCompleted);

    this.deps.logger.info(
      { event: 'workflow.completed', execution_id: execution.id, workflow: execution.workflow_name, duration_ms: durationMs, steps: outcomes.length },
      'workflow completed',
    );

    return { executionId: execution.id, status: 'COMPLETED', steps: outcomes, durationMs };
  }

  private async finishFailed(
    execution: WorkflowExecutionRow,
    definition: WorkflowDefinition,
    saga: SagaExecutionRow | undefined,
    outcomes: StepOutcome[],
    failure: unknown,
    failedStep: string | undefined,
    startedAt: number,
  ): Promise<ExecutionResult> {
    const latest = await this.deps.repository.findExecution(execution.id);
    const currentVersion = latest?.version_lock ?? execution.version_lock;

    const failurePayload = {
      code: (failure as { code?: string }).code ?? 'STEP_FAILED',
      message: failure instanceof Error ? failure.message.slice(0, 500) : String(failure).slice(0, 500),
      failedStep,
      retryable: (failure as { retryable?: boolean }).retryable ?? false,
    };

    // Steps that never ran because the failure short-circuited the workflow are
    // reported as SKIPPED, not as failures: the distinction matters when an
    // operator reads the execution history.
    for (const step of definition.steps) {
      if (step.name === failedStep) continue;
      if (outcomes.some((outcome) => outcome.name === step.name)) continue;
      outcomes.push({ name: step.name, status: 'SKIPPED', durationMs: 0, attempts: 0 });
      await this.deps.repository.updateStep({ executionId: execution.id, stepName: step.name, status: 'SKIPPED' });
    }

    let compensationOutcomes: Array<{ stepName: string; status: string; attempts: number }> = [];

    if (saga) {
      // COMPENSATING is a real, persisted state: operators can see a saga that
      // is mid-compensation, and recovery picks it up after a crash.
      const failedSaga = await this.deps.saga.transition(saga, 'COMPENSATING', { failedStep: failedStep ?? null, failure: failurePayload, compensationStatus: 'IN_PROGRESS' });
      const result = await this.deps.saga.compensate(failedSaga, failure);
      compensationOutcomes = result.map((outcome) => ({ stepName: outcome.stepName, status: outcome.status, attempts: outcome.attempts }));
      const compensationFailed = result.some((outcome) => outcome.status === 'FAILED');

      await this.deps.repository.updateExecutionStatus({
        id: execution.id,
        expectedVersion: currentVersion,
        status: 'FAILED',
        failure: { ...failurePayload, compensation: compensationOutcomes },
        markCompleted: true,
      });

      const finalSaga = await this.deps.saga.transition(failedSaga, compensationFailed ? 'COMPENSATION_FAILED' : 'COMPENSATED', {
        compensationStatus: compensationFailed ? 'FAILED' : 'COMPLETED',
      });

      await this.persistEvent(createEvent(
        compensationFailed ? 'SagaCompensationFailed' : 'SagaCompensated',
        {
          sagaId: finalSaga.id,
          executionId: execution.id,
          workflow: execution.workflow_name,
          failedStep: failedStep ?? null,
          compensations: compensationOutcomes.map((outcome) => ({ step: outcome.stepName, status: outcome.status, attempts: outcome.attempts })),
        },
        { correlationId: execution.correlation_id, producer: 'orchestrator' },
      ), TOPOLOGY.eventsExchange, compensationFailed ? ROUTING_KEYS.sagaCompensationFailed : ROUTING_KEYS.sagaCompensated);
    } else {
      await this.deps.repository.updateExecutionStatus({
        id: execution.id,
        expectedVersion: currentVersion,
        status: 'FAILED',
        failure: failurePayload,
        markCompleted: true,
      });
    }

    const durationMs = Date.now() - startedAt;
    this.deps.metrics.workflowExecutionsTotal.inc({ workflow: execution.workflow_name, status: 'FAILED' });
    this.deps.metrics.workflowExecutionDuration.observe({ workflow: execution.workflow_name, status: 'FAILED' }, durationMs / 1000);

    await this.persistEvent(createEvent(
      'WorkflowFailed',
      { executionId: execution.id, workflow: execution.workflow_name, failure: failurePayload, failedStep: failedStep ?? null },
      { correlationId: execution.correlation_id, producer: 'orchestrator' },
    ), TOPOLOGY.eventsExchange, ROUTING_KEYS.workflowFailed);

    this.deps.logger.error(
      { event: 'workflow.failed', execution_id: execution.id, workflow: execution.workflow_name, failed_step: failedStep, duration_ms: durationMs },
      'workflow failed',
    );

    return {
      executionId: execution.id,
      status: 'FAILED',
      steps: outcomes,
      // Compensation outcome is part of the failure contract: a caller must be
      // able to tell "failed and fully compensated" from "failed with pending
      // compensation".
      failure: { ...failurePayload, compensation: compensationOutcomes },
      durationMs,
    };
  }

  private async finishCancelled(
    execution: WorkflowExecutionRow,
    definition: WorkflowDefinition,
    outcomes: StepOutcome[],
    startedAt: number,
  ): Promise<ExecutionResult> {
    const latest = await this.deps.repository.findExecution(execution.id);
    const currentVersion = latest?.version_lock ?? execution.version_lock;
    for (const step of definition.steps) {
      if (!outcomes.some((outcome) => outcome.name === step.name)) {
        await this.deps.repository.updateStep({ executionId: execution.id, stepName: step.name, status: 'CANCELLED' });
      }
    }

    await this.deps.repository.updateExecutionStatus({
      id: execution.id,
      expectedVersion: currentVersion,
      status: 'CANCELLED',
      failure: { code: 'CANCELLED', message: 'Workflow cancelled by an operator' },
      markCompleted: true,
    });

    await this.persistEvent(createEvent(
      'WorkflowCancelled',
      { executionId: execution.id, workflow: execution.workflow_name },
      { correlationId: execution.correlation_id, producer: 'orchestrator' },
    ), TOPOLOGY.eventsExchange, ROUTING_KEYS.workflowCancelled);

    const durationMs = Date.now() - startedAt;
    this.deps.metrics.workflowExecutionsTotal.inc({ workflow: execution.workflow_name, status: 'CANCELLED' });
    return { executionId: execution.id, status: 'CANCELLED', steps: outcomes, durationMs };
  }

  // -------------------------------------------------------------------------
  // Cancellation
  // -------------------------------------------------------------------------

  public async requestCancellation(executionId: string, actor: string): Promise<WorkflowExecutionRow> {
    const execution = await this.deps.repository.findExecution(executionId);
    if (!execution) throw new NotFoundError('Execution', 'EXECUTION_NOT_FOUND');
    if (!canCancel(execution.status)) {
      throw new ConflictError(`Execution in state ${execution.status} cannot be cancelled`, 'EXECUTION_NOT_CANCELLABLE', {
        status: execution.status,
      });
    }

    const updated = await this.deps.repository.updateExecutionStatus({
      id: execution.id,
      expectedVersion: execution.version_lock,
      status: execution.status,
      cancelRequested: true,
    });

    await this.deps.repository.writeAudit({
      actorId: actor,
      action: 'workflow.cancel.requested',
      resourceType: 'workflow_execution',
      resourceId: execution.id,
      metadata: { workflow: execution.workflow_name, previousStatus: execution.status },
    });

    this.deps.logger.warn({ event: 'workflow.cancel.requested', execution_id: execution.id, actor }, 'cancellation requested');
    return updated ?? execution;
  }

  /** Persists an event in the outbox (called inside the engine's own commits). */
  private async persistEvent(event: EventEnvelope, exchange: string, routingKey: string): Promise<void> {
    try {
      await this.deps.repository.enqueueOutbox(event, exchange, routingKey);
    } catch (error) {
      // The outbox write must never roll back the business transition; the
      // event is also published directly as a best-effort notification.
      this.deps.logger.error({ event: 'outbox.enqueue.failed', event_type: event.eventType, err: error }, 'failed to enqueue outbox event');
      try {
        await this.deps.broker.publishEvent(event, exchange);
      } catch (publishError) {
        this.deps.logger.error({ event: 'event.publish.failed', event_type: event.eventType, err: publishError }, 'failed to publish event');
      }
    }
  }
}

function computeBackoff(attempt: number, step: { retry: { initialDelayMs: number; maxDelayMs: number; backoffMultiplier: number; jitter: boolean } }): number {
  const exponential = step.retry.initialDelayMs * Math.pow(step.retry.backoffMultiplier, Math.max(0, attempt - 1));
  const capped = Math.min(exponential, step.retry.maxDelayMs);
  if (!step.retry.jitter) return Math.round(capped);
  const half = capped / 2;
  return Math.round(half + Math.random() * half);
}

export { resolveReferencePath, isTerminal, assertTransition, TimeoutError };

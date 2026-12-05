/**
 * Saga coordinator.
 *
 * Business compensation, not database rollback
 * ---------------------------------------------
 * A database rollback undoes uncommitted work inside ONE transactional
 * boundary. A distributed transaction spanning several services' databases
 * cannot be rolled back: once the inventory service has committed "reserved",
 * that fact exists. A saga therefore executes *compensating business actions*:
 * a second, new operation ("release the reservation") whose effect is the
 * logical inverse. Compensation is:
 *   - not atomic with the original action (it happens later, over the network);
 *   - not guaranteed to succeed (it is retried and can end in
 *     COMPENSATION_FAILED, requiring operator intervention);
 *   - not a restore of the previous byte-for-byte state (ids, timestamps and
 *     audit rows from the failed attempt remain).
 *
 * Order and idempotency: compensations run in reverse completion order, each
 * with a deterministic idempotency key derived from (sagaId, stepName), so a
 * retried compensation is safe to re-send.
 */
import { randomUUID } from 'node:crypto';
import type { Logger } from 'pino';
import type { Metrics } from '@orbit/core';
import type { OrchestratorRepository, SagaExecutionRow, SagaStepRow } from './repository.js';
import { assertSagaTransition, type SagaState } from './state-machine.js';
import type { CompensationDefinition } from './workflow-definition.js';
import type { ServiceInvoker } from './invoker.js';
import { UpstreamError, computeBackoffDelay } from '@orbit/core';
import { resolveReference, type ExecutionScope, type Reference } from './workflow-definition.js';

export interface SagaStepPlan {
  stepName: string;
  sequence: number;
  service: string;
  operation: string;
  path: string;
  method: 'GET' | 'POST' | 'PUT' | 'PATCH' | 'DELETE';
  compensation?: CompensationDefinition | undefined;
}

export interface CompensationOutcome {
  stepName: string;
  status: 'SUCCEEDED' | 'FAILED' | 'SKIPPED';
  attempts: number;
  error?: unknown;
}

export interface SagaRunResult {
  sagaId: string;
  status: SagaState;
  compensation: CompensationOutcome[];
  failedStep?: string;
  failure?: unknown;
}

export class SagaCoordinator {
  private readonly repository: OrchestratorRepository;
  private readonly invoker: ServiceInvoker;
  private readonly logger: Logger;
  private readonly metrics: Metrics;
  private readonly compensationRetries: number;

  public constructor(deps: {
    repository: OrchestratorRepository;
    invoker: ServiceInvoker;
    logger: Logger;
    metrics: Metrics;
    compensationRetries?: number;
  }) {
    this.repository = deps.repository;
    this.invoker = deps.invoker;
    this.logger = deps.logger;
    this.metrics = deps.metrics;
    this.compensationRetries = deps.compensationRetries ?? 3;
  }

  public async start(input: {
    executionId: string;
    workflowName: string;
    correlationId: string;
    context: Record<string, unknown>;
    deadlineAt: Date | null;
  }): Promise<SagaExecutionRow> {
    return this.repository.createSaga({
      executionId: input.executionId,
      sagaName: `${input.workflowName}-saga`,
      workflowName: input.workflowName,
      correlationId: input.correlationId,
      context: input.context,
      deadlineAt: input.deadlineAt,
    });
  }

  /** Records a participant before its action executes (so a crash is detectable). */
  public async registerStep(saga: SagaExecutionRow, plan: SagaStepPlan, requestPayload: Record<string, unknown>): Promise<SagaStepRow> {
    return this.repository.createSagaStep({
      sagaId: saga.id,
      stepName: plan.stepName,
      sequence: plan.sequence,
      serviceName: plan.service,
      operation: plan.operation,
      requestPayload,
      compensationOperation: plan.compensation?.operation ?? null,
      compensationPayload: plan.compensation?.input ?? null,
    });
  }

  public async markStepRunning(saga: SagaExecutionRow, stepName: string): Promise<void> {
    await this.repository.updateSagaStep({ sagaId: saga.id, stepName, status: 'RUNNING', markStarted: true });
  }

  public async markStepCompleted(saga: SagaExecutionRow, stepName: string, response: unknown, durationMs: number): Promise<void> {
    await this.repository.updateSagaStep({ sagaId: saga.id, stepName, status: 'COMPLETED', responsePayload: response, durationMs });
  }

  public async markStepFailed(saga: SagaExecutionRow, stepName: string, error: unknown, durationMs: number): Promise<void> {
    await this.repository.updateSagaStep({ sagaId: saga.id, stepName, status: 'FAILED', error, durationMs });
  }

  public async transition(saga: SagaExecutionRow, next: SagaState, extra: { failedStep?: string | null; failure?: unknown; compensationStatus?: string | null; markCompleted?: boolean } = {}): Promise<SagaExecutionRow> {
    assertSagaTransition(saga.status, next);
    const updated = await this.repository.updateSagaStatus({
      id: saga.id,
      expectedVersion: saga.version_lock,
      status: next,
      failedStep: extra.failedStep,
      failure: extra.failure,
      compensationStatus: extra.compensationStatus,
      markCompleted: extra.markCompleted ?? (next === 'COMPLETED' || next === 'COMPENSATED' || next === 'FAILED' || next === 'COMPENSATION_FAILED'),
    });
    if (!updated) {
      // Lost a CAS race: another instance advanced this saga. Re-read so the
      // caller sees the authoritative state instead of acting on a stale row.
      const current = await this.repository.findSaga(saga.id);
      if (!current) throw new Error(`Saga ${saga.id} disappeared during transition`);
      return current;
    }
    return updated;
  }

  /**
   * Executes compensation for every completed participant, newest first.
   * Never throws: the returned outcome list is what the caller persists, and a
   * failed compensation is a first-class terminal state, not an exception.
   */
  public async compensate(saga: SagaExecutionRow, reason: unknown): Promise<CompensationOutcome[]> {
    const steps = await this.repository.compensatableSteps(saga.id);
    const outcomes: CompensationOutcome[] = [];

    if (steps.length === 0) {
      this.metrics.sagaCompensationsTotal.inc({ outcome: 'noop' });
      return outcomes;
    }

    for (const step of steps) {
      const outcome = await this.compensateStep(saga, step);
      outcomes.push(outcome);
      this.metrics.sagaCompensationsTotal.inc({ outcome: outcome.status.toLowerCase() });
    }

    const failures = outcomes.filter((outcome) => outcome.status === 'FAILED');
    this.logger.info(
      {
        event: 'saga.compensation.finished',
        saga_id: saga.id,
        compensated: outcomes.length,
        failed: failures.length,
        reason: reason instanceof Error ? reason.message : String(reason).slice(0, 200),
      },
      'saga compensation finished',
    );

    return outcomes;
  }

  /**
   * Resolves the compensation payload at compensation time.
   *
   * The stored `compensation_payload` is a *template* of references
   * (`{"reservationId": {"$ref": "$.steps.reserve-stock.output.data.reservationId"}}`),
   * not a snapshot: the ids only exist after the forward step ran. Resolution
   * happens against the saga context plus the recorded step response.
   *
   * When the definition does not declare an explicit compensation input, the
   * whole forward response is passed as `payload`, which is the convention every
   * ORBIT compensation endpoint understands (they read `payload.<entity>Id`).
   */
  private resolveCompensationPayload(saga: SagaExecutionRow, step: SagaStepRow): Record<string, unknown> {
    const template = step.compensation_payload;
    if (!template || typeof template !== 'object' || Array.isArray(template) || Object.keys(template).length === 0) {
      const response = step.response_payload;
      return response && typeof response === 'object' && !Array.isArray(response) ? { ...(response as Record<string, unknown>) } : {};
    }

    const scope: ExecutionScope = {
      input: saga.context,
      context: {},
      steps: {
        [step.step_name]: {
          output: step.response_payload,
          status: step.status,
        },
      },
    };

    const resolved: Record<string, unknown> = {};
    for (const [key, reference] of Object.entries(template as Record<string, unknown>)) {
      resolved[key] = resolveReference(scope, reference as Reference);
    }
    return resolved;
  }

  private async compensateStep(saga: SagaExecutionRow, step: SagaStepRow): Promise<CompensationOutcome> {
    if (!step.compensation_operation) {
      await this.repository.updateSagaStep({
        sagaId: saga.id,
        stepName: step.step_name,
        status: step.status,
        compensationStatus: 'NOT_REQUIRED',
      });
      return { stepName: step.step_name, status: 'SKIPPED', attempts: 0 };
    }

    const idempotencyKey = `saga:${saga.id}:${step.step_name}:compensate`;
    const payload = this.resolveCompensationPayload(saga, step);

    let lastError: unknown;
    for (let attempt = 1; attempt <= this.compensationRetries; attempt += 1) {
      await this.repository.updateSagaStep({
        sagaId: saga.id,
        stepName: step.step_name,
        status: step.status,
        compensationStatus: 'IN_PROGRESS',
        compensationAttempt: attempt,
      });

      const startedAt = Date.now();
      try {
        const result = await this.invoker.invoke({
          service: step.service_name,
          method: 'POST',
          path: `/internal/v1/${step.service_name.replace(/-service$/, '')}/compensate`,
          body: {
            operation: step.compensation_operation,
            payload,
            reason: 'saga-compensation',
            sagaId: saga.id,
            stepName: step.step_name,
            correlationId: saga.correlation_id,
          },
          timeoutMs: 5_000,
          correlationId: saga.correlation_id,
          idempotencyKey,
        });

        // A compensation that answers 4xx has NOT compensated anything (the
        // domain rejected the request). Treating it as success would silently
        // leave the business effect in place.
        if (result.status < 200 || result.status >= 300) {
          throw new UpstreamError(`Compensation rejected with HTTP ${result.status}`, {
            service: step.service_name,
            status: result.status,
            body: result.body,
            retryable: false,
            code: 'COMPENSATION_REJECTED',
          });
        }

        await this.repository.updateSagaStep({
          sagaId: saga.id,
          stepName: step.step_name,
          status: step.status,
          compensationStatus: 'COMPLETED',
          compensationAttempt: attempt,
          durationMs: Date.now() - startedAt,
        });
        await this.repository.recordCompensation({
          sagaId: saga.id,
          sagaStepId: step.id,
          stepName: step.step_name,
          serviceName: step.service_name,
          operation: step.compensation_operation,
          status: 'SUCCEEDED',
          attempt,
          requestPayload: payload,
          responsePayload: result.body,
          idempotencyKey,
          durationMs: Date.now() - startedAt,
        });

        this.logger.info(
          { event: 'saga.compensation.succeeded', saga_id: saga.id, step: step.step_name, attempt, service: step.service_name },
          'compensation succeeded',
        );
        return { stepName: step.step_name, status: 'SUCCEEDED', attempts: attempt };
      } catch (error) {
        lastError = error;
        const retryable = (error as { retryable?: boolean }).retryable !== false;
        const delay = computeBackoffDelay(attempt, { initialDelayMs: 100, maxDelayMs: 2_000, backoffMultiplier: 2, jitter: true });
        this.logger.warn(
          {
            event: 'saga.compensation.failed_attempt',
            saga_id: saga.id,
            step: step.step_name,
            attempt,
            retryable,
            error: error instanceof Error ? error.message.slice(0, 200) : 'unknown',
          },
          'compensation attempt failed',
        );
        if (!retryable || attempt === this.compensationRetries) break;
        await new Promise((resolve) => setTimeout(resolve, delay));
      }
    }

    await this.repository.updateSagaStep({
      sagaId: saga.id,
      stepName: step.step_name,
      status: step.status,
      compensationStatus: 'FAILED',
      compensationAttempt: this.compensationRetries,
      error: lastError,
    });
    await this.repository.recordCompensation({
      sagaId: saga.id,
      sagaStepId: step.id,
      stepName: step.step_name,
      serviceName: step.service_name,
      operation: step.compensation_operation,
      status: 'FAILED',
      attempt: this.compensationRetries,
      requestPayload: payload,
      error: lastError,
      idempotencyKey,
    });

    this.logger.error(
      { event: 'saga.compensation.exhausted', saga_id: saga.id, step: step.step_name, service: step.service_name },
      'compensation failed after all retries; operator intervention required',
    );
    return { stepName: step.step_name, status: 'FAILED', attempts: this.compensationRetries, error: lastError };
  }

  /** Retries only the compensations that previously failed (operator action). */
  public async retryFailedCompensations(saga: SagaExecutionRow): Promise<CompensationOutcome[]> {
    const steps = await this.repository.manyFailedCompensations(saga.id);
    const outcomes: CompensationOutcome[] = [];
    for (const step of steps) {
      outcomes.push(await this.compensateStep(saga, step));
    }
    const allSucceeded = outcomes.every((outcome) => outcome.status !== 'FAILED');
    const updated = await this.transition(saga, allSucceeded ? 'COMPENSATED' : 'COMPENSATION_FAILED', {
      compensationStatus: allSucceeded ? 'COMPLETED' : 'FAILED',
    });
    this.logger.info({ event: 'saga.compensation.retry_completed', saga_id: updated.id, status: updated.status }, 'compensation retry finished');
    return outcomes;
  }

  public newCorrelationId(): string {
    return randomUUID();
  }
}

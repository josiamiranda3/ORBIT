/**
 * Recovery service.
 *
 * Two independent reconciliation loops:
 *
 * 1. Workflow recovery — executions whose heartbeat stopped (owner crashed) are
 *    resumed from the persisted step state. Steps already SUCCEEDED are not
 *    re-executed, so resumption is cheap and safe.
 *
 * 2. Saga recovery — sagas stuck in STARTED/RUNNING/COMPENSATING (or with a
 *    failed compensation) are inspected:
 *      - RUNNING/STARTED  -> the workflow is gone; drive them to compensation
 *        because the forward path can no longer be proven complete.
 *      - COMPENSATING     -> resume compensation from the pending steps.
 *      - COMPENSATION_FAILED -> retried with backoff, bounded by
 *        `maxRecoveryAttempts` so a permanently broken compensation does not
 *        loop forever; it stays visible for an operator.
 */
import type { Logger } from 'pino';
import type { OrchestratorRepository, SagaExecutionRow, WorkflowExecutionRow } from './repository.js';
import type { SagaCoordinator } from './saga.js';
import type { WorkflowDefinition } from './workflow-definition.js';

export interface RecoveryConfig {
  staleAfterSeconds: number;
  scanIntervalMs: number;
  batchSize: number;
  maxRecoveryAttempts: number;
  /** Re-runs a recovered execution from its persisted step state. */
  resumeExecution: (execution: WorkflowExecutionRow, definition: WorkflowDefinition) => Promise<void>;
  loadDefinition: (name: string, version: number) => Promise<WorkflowDefinition | null>;
}

export interface RecoveryReport {
  scanned: number;
  resumed: number;
  compensated: number;
  compensationFailed: number;
  skipped: number;
  errors: number;
}

export class RecoveryService {
  private readonly repository: OrchestratorRepository;
  private readonly saga: SagaCoordinator;
  private readonly logger: Logger;
  private readonly config: RecoveryConfig;
  private timer: NodeJS.Timeout | undefined;
  private running = false;

  public constructor(deps: { repository: OrchestratorRepository; saga: SagaCoordinator; logger: Logger; config: RecoveryConfig }) {
    this.repository = deps.repository;
    this.saga = deps.saga;
    this.logger = deps.logger;
    this.config = deps.config;
  }

  public async scanOnce(): Promise<RecoveryReport> {
    const report: RecoveryReport = { scanned: 0, resumed: 0, compensated: 0, compensationFailed: 0, skipped: 0, errors: 0 };

    // --- workflows --------------------------------------------------------
    const executions = await this.repository.findStaleExecutions({
      staleAfterSeconds: this.config.staleAfterSeconds,
      limit: this.config.batchSize,
    });

    for (const execution of executions) {
      report.scanned += 1;
      const definition = await this.config.loadDefinition(execution.workflow_name, execution.workflow_version);
      if (!definition) {
        this.logger.error(
          { event: 'recovery.definition_missing', execution_id: execution.id, workflow: execution.workflow_name, version: execution.workflow_version },
          'cannot resume execution: definition is missing',
        );
        report.errors += 1;
        continue;
      }

      // A cancelled or expired execution must not be resumed.
      if (execution.cancel_requested_at) {
        report.skipped += 1;
        continue;
      }
      if (execution.deadline_at && execution.deadline_at.getTime() < Date.now()) {
        report.skipped += 1;
        continue;
      }

      try {
        await this.repository.markExecutionRecovered(execution.id);
        await this.config.resumeExecution(execution, definition);
        report.resumed += 1;
        this.logger.warn(
          { event: 'recovery.execution.resumed', execution_id: execution.id, workflow: execution.workflow_name, status: execution.status },
          'stale execution resumed',
        );
      } catch (error) {
        report.errors += 1;
        this.logger.error({ event: 'recovery.execution.failed', execution_id: execution.id, err: error }, 'execution recovery failed');
      }
    }

    // --- sagas ------------------------------------------------------------
    const sagas = await this.repository.findResumableSagas({
      staleAfterSeconds: this.config.staleAfterSeconds,
      limit: this.config.batchSize,
    });

    for (const saga of sagas) {
      if (saga.recovery_attempts >= this.config.maxRecoveryAttempts) {
        report.skipped += 1;
        continue;
      }

      try {
        await this.repository.markSagaRecovery(saga.id);
        const result = await this.recoverSaga(saga);
        if (result === 'compensated') report.compensated += 1;
        else if (result === 'compensation_failed') report.compensationFailed += 1;
        else report.skipped += 1;
      } catch (error) {
        report.errors += 1;
        this.logger.error({ event: 'recovery.saga.failed', saga_id: saga.id, err: error }, 'saga recovery failed');
      }
    }

    if (report.scanned > 0 || sagas.length > 0) {
      this.logger.info({ event: 'recovery.scan', ...report }, 'recovery scan completed');
    }
    return report;
  }

  private async recoverSaga(saga: SagaExecutionRow): Promise<'compensated' | 'compensation_failed' | 'skipped'> {
    if (saga.status === 'COMPENSATING' || saga.status === 'COMPENSATION_FAILED') {
      const outcomes = await this.saga.compensate(saga, new Error('recovery: resuming interrupted compensation'));
      const failed = outcomes.some((outcome) => outcome.status === 'FAILED');
      const updated = await this.saga.transition(saga, failed ? 'COMPENSATION_FAILED' : 'COMPENSATED', {
        compensationStatus: failed ? 'FAILED' : 'COMPLETED',
      });
      this.logger.warn({ event: 'recovery.saga.compensated', saga_id: updated.id, status: updated.status }, 'interrupted saga compensation resumed');
      return failed ? 'compensation_failed' : 'compensated';
    }

    // STARTED / RUNNING with no live workflow owner: the forward path cannot be
    // proven complete, so the safe action is compensation.
    const compensating = await this.saga.transition(saga, 'COMPENSATING', {
      failure: { code: 'RECOVERED_INCOMPLETE', message: 'Saga was interrupted; compensating completed steps' },
      compensationStatus: 'IN_PROGRESS',
    });
    const outcomes = await this.saga.compensate(compensating, new Error('recovery: saga interrupted'));
    const failed = outcomes.some((outcome) => outcome.status === 'FAILED');
    await this.saga.transition(compensating, failed ? 'COMPENSATION_FAILED' : 'COMPENSATED', {
      compensationStatus: failed ? 'FAILED' : 'COMPLETED',
    });
    return failed ? 'compensation_failed' : 'compensated';
  }

  public start(): void {
    if (this.timer) return;
    this.timer = setInterval(() => {
      if (this.running) return;
      this.running = true;
      void this.scanOnce()
        .catch((error: unknown) => {
          this.logger.error({ event: 'recovery.loop.error', err: error }, 'recovery loop error');
        })
        .finally(() => {
          this.running = false;
        });
    }, this.config.scanIntervalMs);
    this.timer.unref();
  }

  public stop(): void {
    if (this.timer) clearInterval(this.timer);
    this.timer = undefined;
  }
}

/**
 * Orchestrator persistence layer.
 *
 * Concurrency strategy:
 * - Workflow and saga rows carry `version_lock`; every mutation is a
 *   compare-and-swap (`WHERE version_lock = $n`). Two orchestrator instances
 *   can therefore never both advance the same execution.
 * - Outbox inserts happen in the same transaction as the state change, so an
 *   event is published if and only if the state transition committed.
 */
import { ConflictError, type Database } from '@orbit/core';
import type { SagaState, WorkflowState } from './state-machine.js';
import type { WorkflowDefinition } from './workflow-definition.js';

export interface WorkflowExecutionRow {
  id: string;
  workflow_name: string;
  workflow_version: number;
  definition_id: string;
  status: WorkflowState;
  correlation_id: string;
  idempotency_key: string | null;
  input: Record<string, unknown>;
  context: Record<string, unknown>;
  result: unknown;
  failure: unknown;
  current_step: string | null;
  attempt: number;
  saga_execution_id: string | null;
  started_at: Date | null;
  completed_at: Date | null;
  deadline_at: Date | null;
  cancel_requested_at: Date | null;
  heartbeat_at: Date | null;
  owner_instance: string | null;
  created_by: string | null;
  created_at: Date;
  updated_at: Date;
  version_lock: number;
}

export interface WorkflowStepRow {
  id: string;
  execution_id: string;
  step_name: string;
  step_type: string;
  service_name: string | null;
  operation: string | null;
  status: string;
  sequence: number;
  attempt: number;
  max_attempts: number;
  input: Record<string, unknown>;
  output: unknown;
  error: unknown;
  compensation: unknown;
  dependency_names: string[];
  started_at: Date | null;
  completed_at: Date | null;
  duration_ms: number | null;
  created_at: Date;
  updated_at: Date;
}

export interface SagaExecutionRow {
  id: string;
  execution_id: string | null;
  saga_name: string;
  workflow_name: string;
  status: SagaState;
  correlation_id: string;
  context: Record<string, unknown>;
  failed_step: string | null;
  failure: unknown;
  compensation_status: string | null;
  started_at: Date;
  completed_at: Date | null;
  deadline_at: Date | null;
  recovery_attempts: number;
  last_recovery_at: Date | null;
  created_at: Date;
  updated_at: Date;
  version_lock: number;
}

export interface SagaStepRow {
  id: string;
  saga_id: string;
  step_name: string;
  sequence: number;
  service_name: string;
  operation: string;
  status: string;
  attempt: number;
  request_payload: Record<string, unknown>;
  response_payload: unknown;
  compensation_operation: string | null;
  compensation_payload: unknown;
  compensation_status: string;
  compensation_attempt: number;
  error: unknown;
  started_at: Date | null;
  completed_at: Date | null;
  duration_ms: number | null;
  created_at: Date;
  updated_at: Date;
}

export class OrchestratorRepository {
  private readonly db: Database;

  public constructor(db: Database) {
    this.db = db;
  }

  // --- definitions --------------------------------------------------------

  public async upsertDefinition(input: {
    name: string;
    version: number;
    description?: string | undefined;
    definition: WorkflowDefinition;
    checksum: string;
    createdBy: string;
  }): Promise<{ id: string; created: boolean }> {
    return this.db.withTransaction(async (client) => {
      const existing = await client.query<{ id: string; checksum: string }>(
        'SELECT id, checksum FROM workflow_definitions WHERE name = $1 AND version = $2',
        [input.name, input.version],
      );
      const row = existing.rows[0];
      if (row) {
        if (row.checksum === input.checksum) return { id: row.id, created: false };
        // Immutable definitions: a changed body requires a new version. This
        // keeps running executions pinned to the definition they started with.
        throw new ConflictError(
          `Workflow definition "${input.name}" v${input.version} already exists with different content; register a new version`,
          'DEFINITION_VERSION_CONFLICT',
        );
      }

      const inserted = await client.query<{ id: string }>(
        `INSERT INTO workflow_definitions (name, version, description, definition, checksum, created_by)
         VALUES ($1, $2, $3, $4::jsonb, $5, $6) RETURNING id`,
        [input.name, input.version, input.description ?? null, JSON.stringify(input.definition), input.checksum, input.createdBy],
      );
      const created = inserted.rows[0];
      if (!created) throw new Error('definition insert failed');
      return { id: created.id, created: true };
    });
  }

  public async findDefinition(name: string, version?: number): Promise<{ id: string; version: number; definition: WorkflowDefinition; checksum: string } | null> {
    const row = await this.db.one<{ id: string; version: number; definition: WorkflowDefinition; checksum: string }>(
      version === undefined
        ? 'SELECT id, version, definition, checksum FROM workflow_definitions WHERE name = $1 AND is_active ORDER BY version DESC LIMIT 1'
        : 'SELECT id, version, definition, checksum FROM workflow_definitions WHERE name = $1 AND version = $2 AND is_active',
      version === undefined ? [name] : [name, version],
    );
    return row ?? null;
  }

  public async listDefinitions(params: { limit: number; offset: number; name?: string | undefined }): Promise<{ items: Array<{ id: string; name: string; version: number; description: string | null; checksum: string; createdAt: string; usageCount: string }>; total: number }> {
    const values: unknown[] = [];
    let where = 'WHERE d.is_active';
    if (params.name) {
      values.push(`%${params.name}%`);
      where += ` AND d.name ILIKE $${values.length}`;
    }
    const total = await this.db.one<{ total: string }>(`SELECT count(*)::text AS total FROM workflow_definitions d ${where}`, values);
    values.push(params.limit, params.offset);
    const rows = await this.db.many<{ id: string; name: string; version: number; description: string | null; checksum: string; created_at: Date; usage_count: string }>(
      `SELECT d.id, d.name, d.version, d.description, d.checksum, d.created_at,
              (SELECT count(*) FROM workflow_executions e WHERE e.definition_id = d.id)::text AS usage_count
       FROM workflow_definitions d ${where}
       ORDER BY d.name, d.version DESC
       LIMIT $${values.length - 1} OFFSET $${values.length}`,
      values,
    );
    return {
      items: rows.map((row) => ({
        id: row.id,
        name: row.name,
        version: row.version,
        description: row.description,
        checksum: row.checksum,
        createdAt: row.created_at.toISOString(),
        usageCount: row.usage_count,
      })),
      total: Number(total?.total ?? 0),
    };
  }

  // --- executions ---------------------------------------------------------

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
    const row = await this.db.one<WorkflowExecutionRow>(
      `INSERT INTO workflow_executions
         (workflow_name, workflow_version, definition_id, status, correlation_id, idempotency_key,
          input, context, deadline_at, owner_instance, created_by)
       VALUES ($1,$2,$3,'CREATED',$4,$5,$6::jsonb,$7::jsonb, now() + make_interval(secs => $8), $9, $10)
       RETURNING *`,
      [
        input.workflowName,
        input.workflowVersion,
        input.definitionId,
        input.correlationId,
        input.idempotencyKey ?? null,
        JSON.stringify(input.input),
        JSON.stringify(input.context),
        Math.ceil(input.timeoutMs / 1000),
        input.ownerInstance,
        input.createdBy,
      ],
    );
    if (!row) throw new Error('execution insert failed');
    return row;
  }

  public async findExecution(id: string): Promise<WorkflowExecutionRow | null> {
    return this.db.one<WorkflowExecutionRow>('SELECT * FROM workflow_executions WHERE id = $1', [id]);
  }

  public async findExecutionByIdempotencyKey(key: string): Promise<WorkflowExecutionRow | null> {
    return this.db.one<WorkflowExecutionRow>('SELECT * FROM workflow_executions WHERE idempotency_key = $1', [key]);
  }

  /**
   * Compare-and-swap status update. Returns false when the row changed under us
   * (another instance advanced the execution), which the caller must treat as a
   * lost race rather than an error.
   */
  public async updateExecutionStatus(input: {
    id: string;
    expectedVersion: number;
    status: WorkflowState;
    currentStep?: string | null | undefined;
    result?: unknown;
    failure?: unknown;
    cancelRequested?: boolean;
    markStarted?: boolean;
    markCompleted?: boolean;
  }): Promise<WorkflowExecutionRow | null> {
    const sets: string[] = ['status = $3', 'version_lock = version_lock + 1', 'updated_at = now()'];
    const values: unknown[] = [input.id, input.expectedVersion, input.status];

    if (input.currentStep !== undefined) {
      values.push(input.currentStep);
      sets.push(`current_step = $${values.length}`);
    }
    if (input.result !== undefined) {
      values.push(JSON.stringify(input.result));
      sets.push(`result = $${values.length}::jsonb`);
    }
    if (input.failure !== undefined) {
      values.push(JSON.stringify(input.failure));
      sets.push(`failure = $${values.length}::jsonb`);
    }
    if (input.cancelRequested) sets.push('cancel_requested_at = COALESCE(cancel_requested_at, now())');
    if (input.markStarted) sets.push('started_at = COALESCE(started_at, now())');
    if (input.markCompleted) sets.push('completed_at = now()');
    sets.push('heartbeat_at = now()');

    return this.db.one<WorkflowExecutionRow>(
      `UPDATE workflow_executions SET ${sets.join(', ')} WHERE id = $1 AND version_lock = $2 RETURNING *`,
      values,
    );
  }

  public async touchExecution(id: string): Promise<void> {
    await this.db.query('UPDATE workflow_executions SET heartbeat_at = now() WHERE id = $1', [id]);
  }

  /** Records that a stale execution was taken over by this instance. */
  public async markExecutionRecovered(id: string): Promise<void> {
    await this.db.query(
      'UPDATE workflow_executions SET heartbeat_at = now(), attempt = attempt + 1, updated_at = now() WHERE id = $1',
      [id],
    );
  }

  public async setSagaReference(executionId: string, sagaId: string): Promise<void> {
    await this.db.query('UPDATE workflow_executions SET saga_execution_id = $2, updated_at = now() WHERE id = $1', [executionId, sagaId]);
  }

  public async listExecutions(params: {
    limit: number;
    offset: number;
    status?: WorkflowState | undefined;
    workflowName?: string | undefined;
    correlationId?: string | undefined;
  }): Promise<{ items: WorkflowExecutionRow[]; total: number }> {
    const filters: string[] = [];
    const values: unknown[] = [];
    if (params.status) {
      values.push(params.status);
      filters.push(`status = $${values.length}`);
    }
    if (params.workflowName) {
      values.push(params.workflowName);
      filters.push(`workflow_name = $${values.length}`);
    }
    if (params.correlationId) {
      values.push(params.correlationId);
      filters.push(`correlation_id = $${values.length}`);
    }
    const where = filters.length > 0 ? `WHERE ${filters.join(' AND ')}` : '';
    const total = await this.db.one<{ total: string }>(`SELECT count(*)::text AS total FROM workflow_executions ${where}`, values);
    values.push(params.limit, params.offset);
    const items = await this.db.many<WorkflowExecutionRow>(
      `SELECT * FROM workflow_executions ${where} ORDER BY created_at DESC LIMIT $${values.length - 1} OFFSET $${values.length}`,
      values,
    );
    return { items, total: Number(total?.total ?? 0) };
  }

  /** Executions that were left active by a dead instance (recovery scan). */
  public async findStaleExecutions(params: { staleAfterSeconds: number; limit: number }): Promise<WorkflowExecutionRow[]> {
    return this.db.many<WorkflowExecutionRow>(
      `SELECT * FROM workflow_executions
       WHERE status IN ('RUNNING','PENDING','WAITING','COMPENSATING')
         AND (heartbeat_at IS NULL OR heartbeat_at < now() - make_interval(secs => $1))
       ORDER BY created_at
       LIMIT $2`,
      [params.staleAfterSeconds, params.limit],
    );
  }

  public async countByStatus(): Promise<Record<string, number>> {
    const rows = await this.db.many<{ status: string; count: string }>('SELECT status, count(*)::text AS count FROM workflow_executions GROUP BY status');
    return Object.fromEntries(rows.map((row) => [row.status, Number(row.count)]));
  }

  // --- steps --------------------------------------------------------------

  public async upsertStep(input: {
    executionId: string;
    stepName: string;
    stepType: string;
    serviceName?: string | undefined;
    operation?: string | undefined;
    sequence: number;
    maxAttempts: number;
    input: Record<string, unknown>;
    dependencyNames: string[];
    compensation?: unknown;
  }): Promise<WorkflowStepRow> {
    const row = await this.db.one<WorkflowStepRow>(
      `INSERT INTO workflow_steps
         (execution_id, step_name, step_type, service_name, operation, sequence, max_attempts, input, dependency_names, compensation)
       VALUES ($1,$2,$3,$4,$5,$6,$7,$8::jsonb,$9,$10::jsonb)
       ON CONFLICT (execution_id, step_name) DO UPDATE
         SET input = EXCLUDED.input, updated_at = now()
       RETURNING *`,
      [
        input.executionId,
        input.stepName,
        input.stepType,
        input.serviceName ?? null,
        input.operation ?? null,
        input.sequence,
        input.maxAttempts,
        JSON.stringify(input.input),
        input.dependencyNames,
        input.compensation === undefined ? null : JSON.stringify(input.compensation),
      ],
    );
    if (!row) throw new Error('step upsert failed');
    return row;
  }

  public async updateStep(input: {
    executionId: string;
    stepName: string;
    status: string;
    attempt?: number | undefined;
    output?: unknown;
    error?: unknown;
    durationMs?: number | undefined;
    markStarted?: boolean;
  }): Promise<void> {
    const sets = ['status = $3', 'updated_at = now()'];
    const values: unknown[] = [input.executionId, input.stepName, input.status];
    if (input.attempt !== undefined) {
      values.push(input.attempt);
      sets.push(`attempt = $${values.length}`);
    }
    if (input.output !== undefined) {
      values.push(JSON.stringify(input.output));
      sets.push(`output = $${values.length}::jsonb`);
    }
    if (input.error !== undefined) {
      values.push(JSON.stringify(input.error));
      sets.push(`error = $${values.length}::jsonb`);
    }
    if (input.durationMs !== undefined) {
      values.push(input.durationMs);
      sets.push(`duration_ms = $${values.length}`);
    }
    if (input.markStarted) sets.push('started_at = COALESCE(started_at, now())');
    if (input.status !== 'RUNNING') sets.push('completed_at = now()');

    await this.db.query(
      `UPDATE workflow_steps SET ${sets.join(', ')} WHERE execution_id = $1 AND step_name = $2`,
      values,
    );
  }

  public async listSteps(executionId: string): Promise<WorkflowStepRow[]> {
    return this.db.many<WorkflowStepRow>('SELECT * FROM workflow_steps WHERE execution_id = $1 ORDER BY sequence', [executionId]);
  }

  // --- sagas --------------------------------------------------------------

  public async createSaga(input: {
    executionId: string;
    sagaName: string;
    workflowName: string;
    correlationId: string;
    context: Record<string, unknown>;
    deadlineAt: Date | null;
  }): Promise<SagaExecutionRow> {
    const row = await this.db.one<SagaExecutionRow>(
      `INSERT INTO saga_executions (execution_id, saga_name, workflow_name, status, correlation_id, context, deadline_at)
       VALUES ($1,$2,$3,'STARTED',$4,$5::jsonb,$6) RETURNING *`,
      [input.executionId, input.sagaName, input.workflowName, input.correlationId, JSON.stringify(input.context), input.deadlineAt],
    );
    if (!row) throw new Error('saga insert failed');
    return row;
  }

  public async updateSagaStatus(input: {
    id: string;
    expectedVersion: number;
    status: SagaState;
    failedStep?: string | null | undefined;
    failure?: unknown;
    compensationStatus?: string | null | undefined;
    markCompleted?: boolean;
  }): Promise<SagaExecutionRow | null> {
    const sets = ['status = $3', 'version_lock = version_lock + 1', 'updated_at = now()'];
    const values: unknown[] = [input.id, input.expectedVersion, input.status];
    if (input.failedStep !== undefined) {
      values.push(input.failedStep);
      sets.push(`failed_step = $${values.length}`);
    }
    if (input.failure !== undefined) {
      values.push(JSON.stringify(input.failure));
      sets.push(`failure = $${values.length}::jsonb`);
    }
    if (input.compensationStatus !== undefined) {
      values.push(input.compensationStatus);
      sets.push(`compensation_status = $${values.length}`);
    }
    if (input.markCompleted) sets.push('completed_at = now()');
    return this.db.one<SagaExecutionRow>(`UPDATE saga_executions SET ${sets.join(', ')} WHERE id = $1 AND version_lock = $2 RETURNING *`, values);
  }

  public async findSaga(id: string): Promise<SagaExecutionRow | null> {
    return this.db.one<SagaExecutionRow>('SELECT * FROM saga_executions WHERE id = $1', [id]);
  }

  public async findSagaByExecution(executionId: string): Promise<SagaExecutionRow | null> {
    return this.db.one<SagaExecutionRow>('SELECT * FROM saga_executions WHERE execution_id = $1 ORDER BY created_at DESC LIMIT 1', [executionId]);
  }

  public async listSagas(params: { limit: number; offset: number; status?: SagaState | undefined }): Promise<{ items: SagaExecutionRow[]; total: number }> {
    const values: unknown[] = [];
    const where = params.status ? 'WHERE status = $1' : '';
    if (params.status) values.push(params.status);
    const countValues = [...values];
    const total = await this.db.one<{ total: string }>(`SELECT count(*)::text AS total FROM saga_executions ${where}`, countValues);
    values.push(params.limit, params.offset);
    const items = await this.db.many<SagaExecutionRow>(
      `SELECT * FROM saga_executions ${where} ORDER BY created_at DESC LIMIT $${values.length - 1} OFFSET $${values.length}`,
      values,
    );
    return { items, total: Number(total?.total ?? 0) };
  }

  public async createSagaStep(input: {
    sagaId: string;
    stepName: string;
    sequence: number;
    serviceName: string;
    operation: string;
    requestPayload: Record<string, unknown>;
    compensationOperation?: string | null | undefined;
    compensationPayload?: unknown;
  }): Promise<SagaStepRow> {
    const row = await this.db.one<SagaStepRow>(
      `INSERT INTO saga_steps
         (saga_id, step_name, sequence, service_name, operation, status, request_payload,
          compensation_operation, compensation_payload, compensation_status)
       VALUES ($1,$2,$3,$4,$5,'PENDING',$6::jsonb,$7,$8::jsonb,$9)
       ON CONFLICT (saga_id, step_name) DO UPDATE SET updated_at = now()
       RETURNING *`,
      [
        input.sagaId,
        input.stepName,
        input.sequence,
        input.serviceName,
        input.operation,
        JSON.stringify(input.requestPayload),
        input.compensationOperation ?? null,
        input.compensationPayload === undefined ? null : JSON.stringify(input.compensationPayload),
        input.compensationOperation ? 'PENDING' : 'NOT_REQUIRED',
      ],
    );
    if (!row) throw new Error('saga step insert failed');
    return row;
  }

  public async updateSagaStep(input: {
    sagaId: string;
    stepName: string;
    status: string;
    attempt?: number | undefined;
    responsePayload?: unknown;
    error?: unknown;
    durationMs?: number | undefined;
    compensationStatus?: string | undefined;
    compensationAttempt?: number | undefined;
    markStarted?: boolean;
  }): Promise<void> {
    const sets = ['status = $3', 'updated_at = now()'];
    const values: unknown[] = [input.sagaId, input.stepName, input.status];
    if (input.attempt !== undefined) {
      values.push(input.attempt);
      sets.push(`attempt = $${values.length}`);
    }
    if (input.responsePayload !== undefined) {
      values.push(JSON.stringify(input.responsePayload));
      sets.push(`response_payload = $${values.length}::jsonb`);
    }
    if (input.error !== undefined) {
      values.push(JSON.stringify(input.error));
      sets.push(`error = $${values.length}::jsonb`);
    }
    if (input.durationMs !== undefined) {
      values.push(input.durationMs);
      sets.push(`duration_ms = $${values.length}`);
    }
    if (input.compensationStatus !== undefined) {
      values.push(input.compensationStatus);
      sets.push(`compensation_status = $${values.length}`);
    }
    if (input.compensationAttempt !== undefined) {
      values.push(input.compensationAttempt);
      sets.push(`compensation_attempt = $${values.length}`);
    }
    if (input.markStarted) sets.push('started_at = COALESCE(started_at, now())');
    if (input.status === 'COMPLETED' || input.status === 'FAILED') sets.push('completed_at = now()');
    await this.db.query(`UPDATE saga_steps SET ${sets.join(', ')} WHERE saga_id = $1 AND step_name = $2`, values);
  }

  public async listSagaSteps(sagaId: string): Promise<SagaStepRow[]> {
    return this.db.many<SagaStepRow>('SELECT * FROM saga_steps WHERE saga_id = $1 ORDER BY sequence', [sagaId]);
  }

  /** Completed saga steps in reverse order: the compensation order. */
  public async compensatableSteps(sagaId: string): Promise<SagaStepRow[]> {
    return this.db.many<SagaStepRow>(
      `SELECT * FROM saga_steps
       WHERE saga_id = $1 AND status = 'COMPLETED' AND compensation_status IN ('PENDING','IN_PROGRESS','FAILED')
       ORDER BY sequence DESC`,
      [sagaId],
    );
  }

  /** Steps whose compensation failed, for the operator "retry compensation" action. */
  public async manyFailedCompensations(sagaId: string): Promise<SagaStepRow[]> {
    return this.db.many<SagaStepRow>(
      `SELECT * FROM saga_steps
       WHERE saga_id = $1 AND compensation_status = 'FAILED'
       ORDER BY sequence DESC`,
      [sagaId],
    );
  }

  public async recordCompensation(input: {
    sagaId: string;
    sagaStepId: string;
    stepName: string;
    serviceName: string;
    operation: string;
    status: 'PENDING' | 'SUCCEEDED' | 'FAILED' | 'SKIPPED';
    attempt: number;
    requestPayload: Record<string, unknown>;
    responsePayload?: unknown;
    error?: unknown;
    idempotencyKey: string;
    durationMs?: number | undefined;
  }): Promise<void> {
    await this.db.query(
      `INSERT INTO compensation_records
         (saga_id, saga_step_id, step_name, service_name, operation, status, attempt,
          request_payload, response_payload, error, idempotency_key, duration_ms, completed_at)
       VALUES ($1,$2,$3,$4,$5,$6,$7,$8::jsonb,$9::jsonb,$10::jsonb,$11,$12, CASE WHEN $6 = 'PENDING' THEN NULL ELSE now() END)
       ON CONFLICT (idempotency_key) DO UPDATE
         SET status = EXCLUDED.status, attempt = compensation_records.attempt + 1,
             response_payload = EXCLUDED.response_payload, error = EXCLUDED.error,
             duration_ms = EXCLUDED.duration_ms, completed_at = EXCLUDED.completed_at`,
      [
        input.sagaId,
        input.sagaStepId,
        input.stepName,
        input.serviceName,
        input.operation,
        input.status,
        input.attempt,
        JSON.stringify(input.requestPayload),
        input.responsePayload === undefined ? null : JSON.stringify(input.responsePayload),
        input.error === undefined ? null : JSON.stringify(input.error),
        input.idempotencyKey,
        input.durationMs ?? null,
      ],
    );
  }

  public async listCompensations(sagaId: string): Promise<Array<Record<string, unknown>>> {
    return this.db.many('SELECT * FROM compensation_records WHERE saga_id = $1 ORDER BY created_at', [sagaId]);
  }

  /** Sagas interrupted by a crash and still resumable. */
  public async findResumableSagas(params: { staleAfterSeconds: number; limit: number }): Promise<SagaExecutionRow[]> {
    return this.db.many<SagaExecutionRow>(
      `SELECT * FROM saga_executions
       WHERE status IN ('STARTED','RUNNING','COMPENSATING','COMPENSATION_FAILED')
         AND updated_at < now() - make_interval(secs => $1)
       ORDER BY updated_at
       LIMIT $2`,
      [params.staleAfterSeconds, params.limit],
    );
  }

  public async markSagaRecovery(sagaId: string): Promise<void> {
    await this.db.query('UPDATE saga_executions SET recovery_attempts = recovery_attempts + 1, last_recovery_at = now(), updated_at = now() WHERE id = $1', [sagaId]);
  }

  // --- outbox -------------------------------------------------------------

  /**
   * Claims a batch of pending outbox rows by taking a short lease.
   *
   * `FOR UPDATE SKIP LOCKED` alone is not enough: without a state change the
   * row stays PENDING after the claim transaction commits, so a second
   * dispatcher would claim it again and publish a duplicate. The claim
   * therefore flips the row to DISPATCHING with `locked_until`, and rows whose
   * lease expired (crashed dispatcher) are eligible again.
   */
  public async claimOutboxBatch(limit: number, leaseSeconds = 30, lockedBy = 'orchestrator'): Promise<Array<{
    id: string;
    event_id: string;
    event_type: string;
    event_version: number;
    exchange: string;
    routing_key: string;
    producer: string;
    correlation_id: string;
    causation_id: string | null;
    payload: Record<string, unknown>;
    headers: Record<string, unknown>;
    attempts: number;
    max_attempts: number;
  }>> {
    return this.db.many(
      `WITH claimed AS (
         SELECT id FROM outbox_events
         WHERE (status = 'PENDING' AND next_attempt_at <= now())
            OR (status = 'DISPATCHING' AND locked_until IS NOT NULL AND locked_until < now())
         ORDER BY created_at
         LIMIT $1
         FOR UPDATE SKIP LOCKED
       )
       UPDATE outbox_events o
       SET status = 'DISPATCHING',
           attempts = o.attempts + 1,
           locked_until = now() + make_interval(secs => $2),
           locked_by = $3,
           updated_at = now()
       FROM claimed
       WHERE o.id = claimed.id
       RETURNING o.id, o.event_id, o.event_type, o.event_version, o.exchange, o.routing_key,
                 o.producer, o.correlation_id, o.causation_id, o.payload, o.headers, o.attempts, o.max_attempts`,
      [limit, leaseSeconds, lockedBy],
    );
  }

  public async markOutboxPublished(id: string): Promise<void> {
    await this.db.query(
      "UPDATE outbox_events SET status = 'PUBLISHED', published_at = now(), locked_until = NULL, last_error = NULL, updated_at = now() WHERE id = $1",
      [id],
    );
  }

  /**
   * Writes an event to the outbox. Called from the engine so that a workflow
   * state transition and its event are committed by the same transaction.
   */
  public async enqueueOutbox(event: {
    eventId: string;
    eventType: string;
    eventVersion: number;
    correlationId: string;
    causationId: string | null;
    producer: string;
    payload: Record<string, unknown>;
    occurredAt: string;
  }, exchange: string, routingKey: string): Promise<void> {
    await this.db.query(
      `INSERT INTO outbox_events
         (event_id, event_type, event_version, exchange, routing_key, producer,
          correlation_id, causation_id, payload, headers)
       VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9::jsonb,$10::jsonb)
       ON CONFLICT (event_id) DO NOTHING`,
      [
        event.eventId,
        event.eventType,
        event.eventVersion,
        exchange,
        routingKey,
        event.producer,
        event.correlationId,
        event.causationId,
        JSON.stringify(event.payload),
        JSON.stringify({ 'event-type': event.eventType, 'event-version': event.eventVersion, producer: event.producer, 'occurred-at': event.occurredAt }),
      ],
    );
  }

  public async markOutboxFailed(id: string, error: string, maxAttempts: number): Promise<void> {
    await this.db.query(
      `UPDATE outbox_events
       SET status = CASE WHEN attempts >= $3 THEN 'FAILED' ELSE 'PENDING' END,
           last_error = $2,
           locked_until = NULL,
           locked_by = NULL,
           next_attempt_at = now() + make_interval(secs => LEAST(power(2, attempts)::int, 60)),
           updated_at = now()
       WHERE id = $1`,
      [id, error.slice(0, 500), maxAttempts],
    );
  }

  public async outboxPendingCount(): Promise<number> {
    const row = await this.db.one<{ pending: string }>(
      "SELECT count(*)::text AS pending FROM outbox_events WHERE status IN ('PENDING','DISPATCHING')",
    );
    return Number(row?.pending ?? 0);
  }

  public async pendingSagaCount(): Promise<number> {
    const row = await this.db.one<{ pending: string }>(
      "SELECT count(*)::text AS pending FROM saga_executions WHERE status IN ('STARTED','RUNNING','COMPENSATING')",
    );
    return Number(row?.pending ?? 0);
  }

  public async activeWorkflowCounts(): Promise<Record<string, number>> {
    return this.countByStatus();
  }

  // --- audit --------------------------------------------------------------

  public async writeAudit(entry: {
    actorId?: string | undefined;
    actorType?: string | undefined;
    actorRole?: string | undefined;
    action: string;
    resourceType: string;
    resourceId?: string | undefined;
    outcome?: string | undefined;
    requestId?: string | undefined;
    correlationId?: string | undefined;
    traceId?: string | undefined;
    sourceIp?: string | undefined;
    metadata?: Record<string, unknown> | undefined;
  }): Promise<void> {
    await this.db.query(
      `INSERT INTO audit_logs
         (actor_id, actor_type, actor_role, action, resource_type, resource_id, outcome,
          request_id, correlation_id, trace_id, source_ip, metadata)
       VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12::jsonb)`,
      [
        entry.actorId ?? null,
        entry.actorType ?? 'USER',
        entry.actorRole ?? null,
        entry.action,
        entry.resourceType,
        entry.resourceId ?? null,
        entry.outcome ?? 'SUCCESS',
        entry.requestId ?? null,
        entry.correlationId ?? null,
        entry.traceId ?? null,
        entry.sourceIp ?? null,
        JSON.stringify(entry.metadata ?? {}),
      ],
    );
  }

  public async listAudit(params: { limit: number; offset: number; actorId?: string | undefined; resourceType?: string | undefined }): Promise<{ items: Array<Record<string, unknown>>; total: number }> {
    const values: unknown[] = [];
    const filters: string[] = [];
    if (params.actorId) {
      values.push(params.actorId);
      filters.push(`actor_id = $${values.length}`);
    }
    if (params.resourceType) {
      values.push(params.resourceType);
      filters.push(`resource_type = $${values.length}`);
    }
    const where = filters.length > 0 ? `WHERE ${filters.join(' AND ')}` : '';
    const total = await this.db.one<{ total: string }>(`SELECT count(*)::text AS total FROM audit_logs ${where}`, values);
    values.push(params.limit, params.offset);
    const items = await this.db.many(`SELECT * FROM audit_logs ${where} ORDER BY created_at DESC LIMIT $${values.length - 1} OFFSET $${values.length}`, values);
    return { items: items as Array<Record<string, unknown>>, total: Number(total?.total ?? 0) };
  }
}

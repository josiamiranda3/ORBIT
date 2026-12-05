/**
 * Orchestrator REST API.
 */
import { Router, type NextFunction, type Request, type Response } from 'express';
import { z } from 'zod';
import {
  NotFoundError,
  ValidationError,
  asyncHandler,
  buildPaginationMeta,
  parsePagination,
  sendCreated,
  sendPaginated,
  sendSuccess,
  getContext,
  hasPermission,
  AuthorizationError,
  AuthenticationError,
  type Permission,
} from '@orbit/core';

import { validateDefinition } from './workflow-definition.js';
import type { OrchestrationEngine } from './engine.js';
import type { OrchestratorRepository } from './repository.js';
import type { SagaCoordinator } from './saga.js';
import type { RecoveryService } from './recovery.js';

function parseBody<T>(schema: z.ZodType<T>, body: unknown): T {
  const parsed = schema.safeParse(body);
  if (!parsed.success) {
    throw new ValidationError('Request validation failed', parsed.error.issues.map((issue) => ({ field: issue.path.join('.'), message: issue.message })));
  }
  return parsed.data;
}

const executeSchema = z.object({
  input: z.record(z.string(), z.unknown()).default({}),
  context: z.record(z.string(), z.unknown()).optional(),
  correlationId: z.string().min(8).max(128).optional(),
  idempotencyKey: z.string().min(8).max(128).regex(/^[A-Za-z0-9._:-]+$/).optional(),
  version: z.number().int().min(1).optional(),
});

const listExecutionsQuery = z.object({
  status: z.enum(['CREATED', 'PENDING', 'RUNNING', 'WAITING', 'COMPENSATING', 'COMPLETED', 'FAILED', 'CANCELLED']).optional(),
  workflowName: z.string().max(64).optional(),
  correlationId: z.string().max(128).optional(),
});

const listSagasQuery = z.object({
  status: z.enum(['STARTED', 'RUNNING', 'COMPENSATING', 'COMPENSATED', 'COMPLETED', 'FAILED', 'COMPENSATION_FAILED', 'CANCELLED']).optional(),
});

export interface OrchestratorRouterDeps {
  repository: OrchestratorRepository;
  engine: OrchestrationEngine;
  saga: SagaCoordinator;
  recovery: RecoveryService;
  requirePermission: (permission: Permission) => (req: Request, res: Response, next: NextFunction) => void;
  workflowDefinitionSchema: z.ZodType;
}

export function createOrchestratorRouter(deps: OrchestratorRouterDeps): Router {
  const router = Router();
  const { repository, engine, saga } = deps;

  // --- workflow definitions ----------------------------------------------
  router.post(
    '/workflows',
    deps.requirePermission('workflows:write'),
    asyncHandler(async (req: Request, res: Response) => {
      const validation = validateDefinition(req.body);
      if (!validation.ok) {
        throw new ValidationError('Workflow definition is invalid', validation.issues);
      }
      const definition = validation.definition!;
      const { definitionChecksum } = await import('./workflow-definition.js');

      const result = await repository.upsertDefinition({
        name: definition.name,
        version: definition.version,
        description: definition.description,
        definition,
        checksum: definitionChecksum(definition),
        createdBy: req.principal?.id ?? 'system',
      });

      await repository.writeAudit({
        actorId: req.principal?.id,
        actorRole: req.principal?.role,
        action: result.created ? 'workflow.definition.created' : 'workflow.definition.exists',
        resourceType: 'workflow_definition',
        resourceId: result.id,
        metadata: { name: definition.name, version: definition.version, steps: definition.steps.length },
      });

      res.status(result.created ? 201 : 200).json({
        data: {
          id: result.id,
          name: definition.name,
          version: definition.version,
          checksum: definitionChecksum(definition),
          order: validation.order,
          layers: validation.layers,
        },
        meta: {
          requestId: getContext()?.requestId,
          correlationId: getContext()?.correlationId,
          timestamp: new Date().toISOString(),
        },
      });
    }),
  );

  router.get(
    '/workflows',
    deps.requirePermission('workflows:read'),
    asyncHandler(async (req: Request, res: Response) => {
      const pagination = parsePagination(req.query as Record<string, unknown>);
      const name = typeof req.query['name'] === 'string' ? req.query['name'] : undefined;
      const { items, total } = await repository.listDefinitions({ limit: pagination.pageSize, offset: pagination.offset, name });
      sendPaginated(res, items, buildPaginationMeta(pagination.page, pagination.pageSize, total));
    }),
  );

  router.get(
    '/workflows/:workflowName',
    deps.requirePermission('workflows:read'),
    asyncHandler(async (req: Request, res: Response) => {
      const name = String(req.params['workflowName'] ?? '');
      const version = req.query['version'] ? Number(req.query['version']) : undefined;
      const found = await repository.findDefinition(name, version);
      if (!found) throw new NotFoundError('Workflow definition', 'DEFINITION_NOT_FOUND');
      sendSuccess(res, { id: found.id, name, version: found.version, checksum: found.checksum, definition: found.definition });
    }),
  );

  router.post(
    '/workflows/:workflowName/execute',
    deps.requirePermission('workflows:execute'),
    asyncHandler(async (req: Request, res: Response) => {
      const name = String(req.params['workflowName'] ?? '');
      const body = parseBody(executeSchema, req.body ?? {});
      const found = await repository.findDefinition(name, body.version);
      if (!found) throw new NotFoundError('Workflow definition', 'DEFINITION_NOT_FOUND');

      const context = getContext();
      const correlationId = body.correlationId ?? context?.correlationId ?? `wf-${Date.now()}`;

      // Idempotent replay: returning the existing execution avoids starting a
      // second saga for a duplicated client retry.
      if (body.idempotencyKey) {
        const existing = await repository.findExecutionByIdempotencyKey(body.idempotencyKey);
        if (existing) {
          sendSuccess(res, {
            executionId: existing.id,
            status: existing.status,
            idempotentReplay: true,
            workflow: existing.workflow_name,
            correlationId: existing.correlation_id,
          });
          return;
        }
      }

      const result = await engine.execute({
        definition: found,
        workflowName: name,
        workflowVersion: found.version,
        correlationId,
        executionInput: body.input,
        executionContext: body.context ?? {},
        idempotencyKey: body.idempotencyKey,
        createdBy: req.principal?.id ?? 'system',
      });

      await repository.writeAudit({
        actorId: req.principal?.id,
        actorRole: req.principal?.role,
        action: 'workflow.executed',
        resourceType: 'workflow_execution',
        resourceId: result.executionId,
        outcome: result.status === 'COMPLETED' ? 'SUCCESS' : 'FAILURE',
        correlationId,
        metadata: { workflow: name, status: result.status, durationMs: result.durationMs },
      });

      sendCreated(res, result, `/api/v1/executions/${result.executionId}`);
    }),
  );

  router.post(
    '/workflows/:workflowName/cancel',
    deps.requirePermission('workflows:cancel'),
    asyncHandler(async (req: Request, res: Response) => {
      const name = String(req.params['workflowName'] ?? '');
      const cancelBody = req.body as { executionId?: unknown } | undefined;
      const executionId = cancelBody && typeof cancelBody.executionId === 'string' ? cancelBody.executionId : undefined;
      if (!executionId) throw new ValidationError('executionId is required to cancel a workflow');

      const execution = await repository.findExecution(executionId);
      if (!execution) throw new NotFoundError('Execution', 'EXECUTION_NOT_FOUND');
      if (execution.workflow_name !== name) throw new ValidationError('Execution does not belong to the specified workflow');

      const updated = await engine.requestCancellation(executionId, req.principal?.id ?? 'system');
      sendSuccess(res, { executionId: updated.id, status: updated.status, cancelRequestedAt: updated.cancel_requested_at });
    }),
  );

  router.get(
    '/workflows/:workflowName/executions',
    deps.requirePermission('executions:read'),
    asyncHandler(async (req: Request, res: Response) => {
      const name = String(req.params['workflowName'] ?? '');
      const pagination = parsePagination(req.query as Record<string, unknown>);
      const query = parseBody(listExecutionsQuery, req.query);
      const { items, total } = await repository.listExecutions({
        limit: pagination.pageSize,
        offset: pagination.offset,
        workflowName: name,
        status: query.status,
        correlationId: query.correlationId,
      });
      sendPaginated(res, items, buildPaginationMeta(pagination.page, pagination.pageSize, total));
    }),
  );

  router.get(
    '/executions',
    deps.requirePermission('executions:read'),
    asyncHandler(async (req: Request, res: Response) => {
      const pagination = parsePagination(req.query as Record<string, unknown>);
      const query = parseBody(listExecutionsQuery, req.query);
      const { items, total } = await repository.listExecutions({
        limit: pagination.pageSize,
        offset: pagination.offset,
        status: query.status,
        workflowName: query.workflowName,
        correlationId: query.correlationId,
      });
      sendPaginated(res, items, buildPaginationMeta(pagination.page, pagination.pageSize, total));
    }),
  );

  router.get(
    '/executions/:executionId',
    deps.requirePermission('executions:read'),
    asyncHandler(async (req: Request, res: Response) => {
      const execution = await repository.findExecution(String(req.params['executionId'] ?? ''));
      if (!execution) throw new NotFoundError('Execution', 'EXECUTION_NOT_FOUND');
      const steps = await repository.listSteps(execution.id);
      const sagaRow = await repository.findSagaByExecution(execution.id);
      sendSuccess(res, { execution, steps, saga: sagaRow });
    }),
  );

  // --- sagas --------------------------------------------------------------
  router.get(
    '/sagas',
    deps.requirePermission('sagas:read'),
    asyncHandler(async (req: Request, res: Response) => {
      const pagination = parsePagination(req.query as Record<string, unknown>);
      const query = parseBody(listSagasQuery, req.query);
      const { items, total } = await repository.listSagas({
        limit: pagination.pageSize,
        offset: pagination.offset,
        status: query.status,
      });
      sendPaginated(res, items, buildPaginationMeta(pagination.page, pagination.pageSize, total));
    }),
  );

  router.get(
    '/sagas/:sagaId',
    deps.requirePermission('sagas:read'),
    asyncHandler(async (req: Request, res: Response) => {
      const found = await repository.findSaga(String(req.params['sagaId'] ?? ''));
      if (!found) throw new NotFoundError('Saga', 'SAGA_NOT_FOUND');
      const steps = await repository.listSagaSteps(found.id);
      const compensations = await repository.listCompensations(found.id);
      sendSuccess(res, { saga: found, steps, compensations });
    }),
  );

  router.post(
    '/sagas/:sagaId/retry-compensation',
    deps.requirePermission('sagas:compensate'),
    asyncHandler(async (req: Request, res: Response) => {
      const found = await repository.findSaga(String(req.params['sagaId'] ?? ''));
      if (!found) throw new NotFoundError('Saga', 'SAGA_NOT_FOUND');
      if (found.status !== 'COMPENSATION_FAILED') {
        throw new ValidationError(`Saga in state ${found.status} has no failed compensation to retry`, { status: found.status });
      }
      const outcomes = await saga.retryFailedCompensations(found);
      const remaining = outcomes.filter((outcome) => outcome.status === 'FAILED');
      await repository.writeAudit({
        actorId: req.principal?.id,
        actorRole: req.principal?.role,
        action: 'saga.compensation.retried',
        resourceType: 'saga_execution',
        resourceId: found.id,
        outcome: remaining.length === 0 ? 'SUCCESS' : 'FAILURE',
        metadata: { outcomes },
      });
      sendSuccess(res, { sagaId: found.id, outcomes, allCompensated: remaining.length === 0 });
    }),
  );

  // --- operations ---------------------------------------------------------
  router.post(
    '/operations/recovery/run',
    deps.requirePermission('admin:all'),
    asyncHandler(async (_req: Request, res: Response) => {
      const report = await deps.recovery.scanOnce();
      sendSuccess(res, report);
    }),
  );

  router.get(
    '/operations/stats',
    deps.requirePermission('monitoring:read'),
    asyncHandler(async (_req: Request, res: Response) => {
      const [workflows, sagas, outboxPending] = await Promise.all([
        repository.activeWorkflowCounts(),
        repository.pendingSagaCount(),
        repository.outboxPendingCount(),
      ]);
      sendSuccess(res, { workflows, pendingSagas: sagas, outboxPending, timestamp: new Date().toISOString() });
    }),
  );

  return router;
}

export { hasPermission, AuthorizationError, AuthenticationError };

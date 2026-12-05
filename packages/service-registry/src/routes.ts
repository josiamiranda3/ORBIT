/**
 * Service Registry — REST routes.
 *
 * Controllers stay thin: validate, delegate to the service, format the
 * response. No SQL, no domain rules.
 */
import { Router, type Request, type Response } from 'express';
import type { z } from 'zod';
import {
  AuthenticationError,
  NotFoundError,
  ValidationError,
  asyncHandler,
  buildPaginationMeta,
  parsePagination,
  sendCreated,
  sendPaginated,
  sendSuccess,
} from '@orbit/core';
import {
  discoveryQuerySchema,
  listServicesQuerySchema,
  registerServiceSchema,
  updateInstanceSchema,
  heartbeatSchema,
} from './domain.js';
import type { RegistryService } from './service.js';
import type { HealthProber } from './health-prober.js';

function parseBody<T>(schema: z.ZodType<T>, body: unknown): T {
  const parsed = schema.safeParse(body);
  if (!parsed.success) {
    throw new ValidationError('Request validation failed', parsed.error.issues.map((issue) => ({ field: issue.path.join('.'), message: issue.message })));
  }
  return parsed.data;
}

function parseQuery<T>(schema: z.ZodType<T>, query: unknown): T {
  const parsed = schema.safeParse(query);
  if (!parsed.success) {
    throw new ValidationError('Invalid query parameters', parsed.error.issues.map((issue) => ({ field: issue.path.join('.'), message: issue.message })));
  }
  return parsed.data;
}

export interface RegistryRouterDeps {
  service: RegistryService;
  prober: HealthProber;
  requireWriteAccess: (req: Request) => void;
}

export function createRegistryRouter(deps: RegistryRouterDeps): Router {
  const router = Router();
  const { service, prober } = deps;

  // -------------------------------------------------------------------------
  // Service registry
  // -------------------------------------------------------------------------
  router.post(
    '/registry/services',
    asyncHandler(async (req: Request, res: Response) => {
      deps.requireWriteAccess(req);
      const input = parseBody(registerServiceSchema, req.body);
      const result = await service.register(input);
      sendCreated(res, result.instance, `/api/v1/registry/services/${encodeURIComponent(result.instance.serviceName)}`);
    }),
  );

  router.get(
    '/registry/services',
    asyncHandler(async (req: Request, res: Response) => {
      const pagination = parsePagination(req.query as Record<string, unknown>);
      const query = parseQuery(listServicesQuerySchema, req.query);
      const { services, total } = await service.list({
        limit: pagination.pageSize,
        offset: pagination.offset,
        search: query.search,
        healthStatus: query.healthStatus,
        instanceStatus: query.instanceStatus,
        includeInstances: query.includeInstances,
      });
      sendPaginated(res, services, buildPaginationMeta(pagination.page, pagination.pageSize, total));
    }),
  );

  router.get(
    '/registry/services/:serviceName',
    asyncHandler(async (req: Request, res: Response) => {
      const serviceName = String(req.params['serviceName'] ?? '');
      const record = await service.get(serviceName);
      sendSuccess(res, record);
    }),
  );

  router.patch(
    '/registry/services/:serviceName/instances/:instanceId',
    asyncHandler(async (req: Request, res: Response) => {
      deps.requireWriteAccess(req);
      const serviceName = String(req.params['serviceName'] ?? '');
      const instanceId = String(req.params['instanceId'] ?? '');
      const update = parseBody(updateInstanceSchema, req.body);
      // Metadata/weight/version updates are expressed as a re-registration of
      // the same instance, which keeps one code path for both operations.
      const existing = await service.get(serviceName);
      const target = existing.instances?.find((instance) => instance.instanceId === instanceId || instance.id === instanceId);
      if (!target) throw new NotFoundError('Service instance', 'INSTANCE_NOT_FOUND');
      const merged = await service.register({
        serviceName,
        instanceId: target.instanceId,
        host: target.host,
        port: target.port,
        protocol: target.protocol,
        basePath: target.basePath,
        version: update.version ?? target.version,
        weight: update.weight ?? target.weight,
        healthCheckPath: update.healthCheckPath ?? target.healthCheckPath,
        ttlSeconds: update.ttlSeconds ?? 45,
        metadata: update.metadata ?? target.metadata,
      });
      sendSuccess(res, merged.instance);
    }),
  );

  router.delete(
    '/registry/services/:serviceName',
    asyncHandler(async (req: Request, res: Response) => {
      deps.requireWriteAccess(req);
      const serviceName = String(req.params['serviceName'] ?? '');
      const instanceId = typeof req.query['instanceId'] === 'string' ? req.query['instanceId'] : undefined;
      if (instanceId) {
        await service.deregister(serviceName, instanceId);
      } else {
        // Deregistering without an instance id removes every instance of the
        // service; this is an operator action and is logged accordingly.
        const record = await service.get(serviceName);
        for (const instance of record.instances ?? []) {
          await service.deregister(serviceName, instance.instanceId);
        }
      }
      sendSuccess(res, { service: serviceName, instanceId: instanceId ?? 'all', deregistered: true });
    }),
  );

  router.post(
    '/registry/services/:serviceName/heartbeat',
    asyncHandler(async (req: Request, res: Response) => {
      deps.requireWriteAccess(req);
      const serviceName = String(req.params['serviceName'] ?? '');
      const body = parseBody(heartbeatSchema, req.body ?? {});
      const instanceId = typeof req.query['instanceId'] === 'string' ? req.query['instanceId'] : (req.header('x-orbit-instance-id') ?? undefined);
      if (!instanceId) throw new AuthenticationError('Instance identity is required for heartbeat', 'INSTANCE_ID_REQUIRED');
      const instance = await service.heartbeat(serviceName, instanceId, 45, undefined);
      sendSuccess(res, { ...instance, ackStatus: body.status ?? instance.healthStatus });
    }),
  );

  // -------------------------------------------------------------------------
  // Discovery
  // -------------------------------------------------------------------------
  router.get(
    '/discovery/:serviceName',
    asyncHandler(async (req: Request, res: Response) => {
      const serviceName = String(req.params['serviceName'] ?? '');
      const query = parseQuery(discoveryQuerySchema, req.query);
      const result = await service.discover(serviceName, query);
      sendSuccess(res, result);
    }),
  );

  // -------------------------------------------------------------------------
  // Internal operational endpoints
  // -------------------------------------------------------------------------
  router.get(
    '/registry/health',
    asyncHandler(async (_req: Request, res: Response) => {
      sendSuccess(res, await service.healthSummary());
    }),
  );

  router.post(
    '/registry/health/probe',
    asyncHandler(async (req: Request, res: Response) => {
      deps.requireWriteAccess(req);
      const result = await prober.sweep();
      sendSuccess(res, result);
    }),
  );

  return router;
}

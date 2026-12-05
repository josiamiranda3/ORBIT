/**
 * Gateway control-plane and data-plane routes.
 */
import { Router, type NextFunction, type Request, type Response } from 'express';
import type { z } from 'zod';
import {
  AuthenticationError,
  NotFoundError,
  ValidationError,
  asyncHandler,
  buildPaginationMeta,
  hashRefreshToken,
  issueAccessToken,
  parsePagination,
  sendCreated,
  sendNoContent,
  sendPaginated,
  sendSuccess,
  verifyPassword,
  generateRefreshToken,
  type Metrics,
  type Permission,
  type CircuitBreakerRegistry,
} from '@orbit/core';
import type { Logger } from 'pino';
import { createRouteSchema, updateRouteSchema, loginSchema, refreshSchema, createClientSchema, createApiKeySchema, matchRoute } from './domain.js';
import type { GatewayRepository } from './repository.js';
import type { ProxyEngine } from './proxy.js';
import { createApiKeyMaterial } from './auth.js';
import type { AuthConfig } from './auth.js';
import type { DiscoveryClient } from './discovery-client.js';

function parseBody<T>(schema: z.ZodType<T>, body: unknown): T {
  const parsed = schema.safeParse(body);
  if (!parsed.success) {
    throw new ValidationError('Request validation failed', parsed.error.issues.map((issue) => ({ field: issue.path.join('.'), message: issue.message })));
  }
  return parsed.data;
}

export interface GatewayRouterDeps {
  repository: GatewayRepository;
  proxy: ProxyEngine;
  discovery: DiscoveryClient;
  authConfig: AuthConfig;
  metrics: Metrics;
  logger: Logger;
  requirePermission: (permission: Permission) => (req: Request, res: Response, next: (err?: unknown) => void) => void;
  requireAuth: () => (req: Request, res: Response, next: (err?: unknown) => void) => void;
  /** Invalidated after any route mutation so changes apply immediately. */
  cache?: RouteCache;
  /** Shared breaker registry, surfaced by the monitoring endpoints. */
  breakers?: CircuitBreakerRegistry;
  /** Signs internal calls (monitoring proxies to the orchestrator). */
  serviceAuthHeader?: () => string;
}

export function createGatewayControlRouter(deps: GatewayRouterDeps): Router {
  const router = Router();
  const { repository, authConfig } = deps;

  // --- routes CRUD ---------------------------------------------------------
  router.get(
    '/gateway/routes',
    deps.requirePermission('gateway:routes:read'),
    asyncHandler(async (req: Request, res: Response) => {
      const pagination = parsePagination(req.query as Record<string, unknown>);
      const activeOnly = req.query['includeInactive'] !== 'true';
      const targetService = typeof req.query['targetService'] === 'string' ? req.query['targetService'] : undefined;
      const { routes, total } = await repository.listRoutes({
        limit: pagination.pageSize,
        offset: pagination.offset,
        activeOnly,
        targetService,
      });
      sendPaginated(res, routes, buildPaginationMeta(pagination.page, pagination.pageSize, total));
    }),
  );

  router.post(
    '/gateway/routes',
    deps.requirePermission('gateway:routes:write'),
    asyncHandler(async (req: Request, res: Response) => {
      const input = parseBody(createRouteSchema, req.body);
      const route = await repository.createRoute(input, req.principal?.id ?? 'system');
      deps.cache?.invalidate();
      deps.discovery.invalidate(input.targetService);
      deps.logger.info({ event: 'gateway.route.created', route: route.name, target: route.targetService, actor: req.principal?.id }, 'route created');
      sendCreated(res, route, `/api/v1/gateway/routes/${route.id}`);
    }),
  );

  router.get(
    '/gateway/routes/:routeId',
    deps.requirePermission('gateway:routes:read'),
    asyncHandler(async (req: Request, res: Response) => {
      const route = await repository.findRouteById(String(req.params['routeId'] ?? ''));
      if (!route) throw new NotFoundError('Route', 'ROUTE_NOT_FOUND');
      sendSuccess(res, route);
    }),
  );

  router.patch(
    '/gateway/routes/:routeId',
    deps.requirePermission('gateway:routes:write'),
    asyncHandler(async (req: Request, res: Response) => {
      const patch = parseBody(updateRouteSchema, req.body);
      const route = await repository.updateRoute(String(req.params['routeId'] ?? ''), patch);
      if (!route) throw new NotFoundError('Route', 'ROUTE_NOT_FOUND');
      deps.cache?.invalidate();
      sendSuccess(res, route);
    }),
  );

  router.delete(
    '/gateway/routes/:routeId',
    deps.requirePermission('gateway:routes:write'),
    asyncHandler(async (req: Request, res: Response) => {
      const removed = await repository.deleteRoute(String(req.params['routeId'] ?? ''));
      if (!removed) throw new NotFoundError('Route', 'ROUTE_NOT_FOUND');
      deps.cache?.invalidate();
      sendNoContent(res);
    }),
  );

  router.get(
    '/gateway/health',
    asyncHandler(async (_req: Request, res: Response) => {
      const overview = await repository.systemOverview();
      const cache = deps.discovery.cacheStats();
      sendSuccess(res, { status: 'UP', controlPlane: overview, discoveryCache: cache, timestamp: new Date().toISOString() });
    }),
  );

  // --- monitoring ---------------------------------------------------------
  /**
   * Operator-facing aggregate. Reads the same tables the control plane uses, so
   * it cannot disagree with what actually happened (no parallel truth).
   */
  router.get(
    '/monitoring/overview',
    deps.requirePermission('monitoring:read'),
    asyncHandler(async (_req: Request, res: Response) => {
      const overview = await repository.systemOverview();
      const cache = deps.discovery.cacheStats();
      const breakers = Object.fromEntries(
        Object.entries(deps.breakers?.snapshots() ?? {}).map(([target, snapshot]) => [
          target,
          { state: snapshot.state, failuresInWindow: snapshot.failuresInWindow, rejectedCalls: snapshot.rejectedCalls },
        ]),
      );
      sendSuccess(res, {
        status: 'UP',
        controlPlane: overview,
        discoveryCache: cache,
        breakers,
        timestamp: new Date().toISOString(),
      });
    }),
  );

  router.get(
    '/monitoring/services',
    deps.requirePermission('monitoring:read'),
    asyncHandler(async (_req: Request, res: Response) => {
      const { routes, total } = await repository.listRoutes({ limit: 200, offset: 0, activeOnly: true });
      const byService = new Map<string, { targetService: string; routes: string[] }>();
      for (const route of routes) {
        const entry = byService.get(route.targetService) ?? { targetService: route.targetService, routes: [] };
        entry.routes.push(route.name);
        byService.set(route.targetService, entry);
      }
      // The registry is authoritative for instance health; the gateway exposes
      // which services it is configured to route to and its local cache view.
      const services = [];
      for (const [targetService, entry] of byService) {
        try {
          const instances = await deps.discovery.resolve(targetService);
          services.push({
            ...entry,
            instances: instances.map((instance) => ({ instanceId: instance.instanceId, healthStatus: instance.healthStatus, baseUrl: instance.baseUrl, weight: instance.weight })),
            healthyInstances: instances.length,
          });
        } catch (error) {
          services.push({ ...entry, instances: [], healthyInstances: 0, error: error instanceof Error ? error.message : 'discovery failed' });
        }
      }
      sendSuccess(res, { services, totalRoutes: total, timestamp: new Date().toISOString() });
    }),
  );

  router.get(
    '/monitoring/workflows',
    deps.requirePermission('monitoring:read'),
    asyncHandler(async (_req: Request, res: Response) => {
      // The gateway does not own workflow state; it proxies the orchestrator's
      // operational counters so a single base URL serves the whole monitoring
      // surface for a dashboard.
      const url = `${process.env['ORCHESTRATOR_URL'] ?? 'http://localhost:18082'}/api/v1/operations/stats`;
      try {
        const response = await fetch(url, {
          headers: { accept: 'application/json', 'x-service-auth': deps.serviceAuthHeader?.() ?? '' },
          signal: AbortSignal.timeout(3_000),
        });
        if (!response.ok) throw new Error(`orchestrator returned HTTP ${response.status}`);
        const body = (await response.json()) as { data?: unknown };
        sendSuccess(res, { ...(body.data as object), timestamp: new Date().toISOString() });
      } catch (error) {
        sendSuccess(res, {
          available: false,
          reason: error instanceof Error ? error.message : 'orchestrator unreachable',
          timestamp: new Date().toISOString(),
        });
      }
    }),
  );

  router.get(
    '/monitoring/metrics',
    deps.requirePermission('monitoring:read'),
    asyncHandler(async (_req: Request, res: Response) => {
      // A JSON projection of the counters that matter most. `/metrics` remains
      // the canonical Prometheus endpoint; this exists for CLI tooling.
      const rendered = await deps.metrics.render();
      const counters: Record<string, number> = {};
      for (const line of rendered.split('\n')) {
        if (line.startsWith('#') || line.trim() === '') continue;
        const match = /^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{[^}]*\})?\s+([0-9.eE+-]+)$/.exec(line);
        if (!match) continue;
        const name = match[1] as string;
        const value = Number(match[3]);
        if (!Number.isFinite(value)) continue;
        counters[name] = (counters[name] ?? 0) + value;
      }
      const breakers = Object.fromEntries(Object.entries(deps.breakers?.snapshots() ?? {}).map(([target, snapshot]) => [target, snapshot.state]));
      sendSuccess(res, { counters, breakers, timestamp: new Date().toISOString() });
    }),
  );

  // --- identity -----------------------------------------------------------
  router.post(
    '/auth/login',
    asyncHandler(async (req: Request, res: Response) => {
      const input = parseBody(loginSchema, req.body);
      const user = await repository.findUserByEmail(input.email);
      // Uniform failure: do not reveal whether the email exists.
      if (!user || !user.is_active) throw new AuthenticationError('Invalid credentials', 'INVALID_CREDENTIALS');
      const passwordOk = await verifyPassword(input.password, user.password_hash);
      if (!passwordOk) throw new AuthenticationError('Invalid credentials', 'INVALID_CREDENTIALS');

      const access = issueAccessToken(authConfig.jwt, {
        subject: user.id,
        role: user.role as never,
        type: 'user',
        tokenVersion: user.token_version,
      });
      const refresh = generateRefreshToken();
      await repository.insertRefreshToken({
        userId: user.id,
        tokenHash: refresh.hash,
        ttlSeconds: authConfig.jwt.refreshTtlSeconds,
        userAgent: req.header('user-agent'),
        ip: req.ip,
      });
      await repository.touchLogin(user.id);

      sendSuccess(res, {
        accessToken: access.token,
        refreshToken: refresh.token,
        tokenType: 'Bearer',
        expiresIn: access.expiresIn,
        role: user.role,
      });
    }),
  );

  router.post(
    '/auth/refresh',
    asyncHandler(async (req: Request, res: Response) => {
      const input = parseBody(refreshSchema, req.body);
      const hash = hashRefreshToken(input.refreshToken);
      const record = await repository.consumeRefreshToken(hash);
      if (!record) throw new AuthenticationError('Invalid refresh token', 'REFRESH_TOKEN_INVALID');
      if (record.revoked_at) {
        // Reuse of a rotated token is a compromise signal: kill the family.
        await repository.revokeAllUserTokens(record.user_id);
        throw new AuthenticationError('Refresh token has already been used; all sessions revoked', 'REFRESH_TOKEN_REUSED');
      }
      if (record.expires_at.getTime() < Date.now()) throw new AuthenticationError('Refresh token expired', 'REFRESH_TOKEN_EXPIRED');

      const user = await repository.findUserById(record.user_id);
      if (!user || !user.is_active) throw new AuthenticationError('User is inactive', 'USER_INACTIVE');

      const next = generateRefreshToken();
      const newId = await repository.insertRefreshToken({
        userId: user.id,
        tokenHash: next.hash,
        ttlSeconds: authConfig.jwt.refreshTtlSeconds,
        userAgent: req.header('user-agent'),
        ip: req.ip,
      });
      await repository.revokeRefreshToken(record.id, newId);

      const access = issueAccessToken(authConfig.jwt, {
        subject: user.id,
        role: user.role as never,
        type: 'user',
        tokenVersion: user.token_version,
      });

      sendSuccess(res, { accessToken: access.token, refreshToken: next.token, tokenType: 'Bearer', expiresIn: access.expiresIn, role: user.role });
    }),
  );

  router.post(
    '/auth/logout',
    asyncHandler(async (req: Request, res: Response) => {
      const input = parseBody(refreshSchema, req.body);
      const record = await repository.consumeRefreshToken(hashRefreshToken(input.refreshToken));
      if (record) await repository.revokeRefreshToken(record.id);
      sendSuccess(res, { revoked: Boolean(record) });
    }),
  );

  // --- clients and API keys ----------------------------------------------
  router.post(
    '/clients',
    deps.requirePermission('clients:write'),
    asyncHandler(async (req: Request, res: Response) => {
      const input = parseBody(createClientSchema, req.body);
      const existing = await repository.findClientByExternalId(input.clientId);
      if (existing) throw new ValidationError('Client already exists', { clientId: input.clientId });
      const client = await repository.createClient(input);
      sendCreated(res, client, `/api/v1/clients/${client.client_id}`);
    }),
  );

  router.post(
    '/clients/:clientId/api-keys',
    deps.requirePermission('clients:write'),
    asyncHandler(async (req: Request, res: Response) => {
      const clientId = String(req.params['clientId'] ?? '');
      const input = parseBody(createApiKeySchema, req.body);
      const client = await repository.findClientByExternalId(clientId);
      if (!client) throw new NotFoundError('Client', 'CLIENT_NOT_FOUND');

      const material = createApiKeyMaterial();
      const created = await repository.createApiKey({
        clientId: client.id,
        name: input.name,
        keyPrefix: material.prefix,
        keyHash: material.hash,
        role: input.role,
        scopes: input.scopes,
        expiresInDays: input.expiresInDays,
        rateLimitRps: input.rateLimitRps,
        rateLimitBurst: input.rateLimitBurst,
      });

      deps.logger.info({ event: 'gateway.apikey.created', client: clientId, key_id: created.id, actor: req.principal?.id }, 'api key created');
      // The plaintext key is returned exactly once and never stored.
      sendCreated(res, { id: created.id, apiKey: material.apiKey, prefix: material.prefix, warning: 'Store this key now; it will not be shown again.' });
    }),
  );

  return router;
}

/**
 * Data-plane router: matches the incoming request against registered routes and
 * proxies it. Mounted last so control-plane paths always win.
 */
export function createDataPlaneRouter(deps: {
  repository: GatewayRepository;
  proxy: ProxyEngine;
  routeCache: RouteCache;
  requireAuth: () => (req: Request, res: Response, next: (err?: unknown) => void) => void;
  /** Invalidated after any route mutation so changes apply immediately. */
  cache?: RouteCache;
  /** Shared breaker registry, surfaced by the monitoring endpoints. */
  breakers?: CircuitBreakerRegistry;
  /** Signs internal calls (monitoring proxies to the orchestrator). */
  serviceAuthHeader?: () => string;
}): Router {
  const router = Router();

  router.use((req: Request, res: Response, next: NextFunction) => {
    void (async () => {
      const routes = await deps.routeCache.get();
      // `req.path` is relative to the mount point (`/api/v1`), while route
      // prefixes are absolute (`/api/v1/payments`). Matching must use the full
      // path or no route ever matches the mounted data plane.
      const fullPath = `${req.baseUrl}${req.path}` || '/';
      const route = matchRoute(routes, req.method, fullPath);
      if (!route) {
        next();
        return;
      }

      (req as Request & { matchedRoute?: typeof route }).matchedRoute = route;
      res.setHeader('x-orbit-route', route.name);
      res.setHeader('x-orbit-api-version', route.apiVersion);

      if (route.authRequired) {
        deps.requireAuth()(req, res, (error?: unknown) => {
          if (error) {
            next(error);
            return;
          }
          void proxyRequest(route, req, res, fullPath).catch(next);
        });
        return;
      }
      await proxyRequest(route, req, res, fullPath).catch(next);
    })().catch(next);
  });

  async function proxyRequest(route: NonNullable<ReturnType<typeof matchRoute>>, req: Request, res: Response, fullPath: string): Promise<void> {
    const result = await deps.proxy.execute(
      route,
      {
        method: req.method,
        path: fullPath,
        search: req.originalUrl.includes('?') ? `?${req.originalUrl.split('?').slice(1).join('?')}` : '',
        headers: req.headers,
        body: serializeBody(req.body),
        clientIp: req.ip,
      },
      { idempotent: req.header('idempotency-key') !== undefined },
    );

    res.status(result.status);
    for (const [key, value] of Object.entries(result.headers)) res.setHeader(key, value);
    res.setHeader('x-orbit-upstream', `${result.upstream.service}/${result.upstream.instanceId}`);
    res.setHeader('x-orbit-attempts', String(result.attempts));
    res.setHeader('x-orbit-duration-ms', String(result.durationMs));
    res.send(result.body);
  }

  return router;
}

function serializeBody(body: unknown): Buffer | undefined {
  if (body === undefined || body === null) return undefined;
  if (typeof body === 'object' && Object.keys(body as Record<string, unknown>).length === 0) return undefined;
  return Buffer.from(JSON.stringify(body));
}

/** Short-lived route cache (routes change rarely, reads are constant). */
export class RouteCache {
  private readonly repository: GatewayRepository;
  private readonly ttlMs: number;
  private cached: { routes: Awaited<ReturnType<GatewayRepository['listRoutes']>>['routes']; fetchedAt: number } | undefined;

  public constructor(repository: GatewayRepository, ttlMs = 2_000) {
    this.repository = repository;
    this.ttlMs = ttlMs;
  }

  public async get(): Promise<Awaited<ReturnType<GatewayRepository['listRoutes']>>['routes']> {
    const now = Date.now();
    if (this.cached && now - this.cached.fetchedAt < this.ttlMs) return this.cached.routes;
    const { routes } = await this.repository.listRoutes({ limit: 500, offset: 0, activeOnly: true });
    this.cached = { routes, fetchedAt: now };
    return routes;
  }

  public invalidate(): void {
    this.cached = undefined;
  }
}

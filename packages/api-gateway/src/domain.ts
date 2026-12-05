/**
 * Gateway domain model: routes, upstream instances, auth principals.
 */
import { z } from 'zod';
import { ROLES, type NodePrincipal } from '@orbit/core';

export const LOAD_BALANCERS = ['ROUND_ROBIN', 'WEIGHTED_ROUND_ROBIN', 'LEAST_CONNECTIONS'] as const;
export type LoadBalancingStrategyName = (typeof LOAD_BALANCERS)[number];

const httpMethods = ['GET', 'POST', 'PUT', 'PATCH', 'DELETE', 'HEAD', 'OPTIONS'] as const;

export const retryPolicySchema = z.object({
  maxAttempts: z.number().int().min(1).max(5).default(2),
  initialDelayMs: z.number().int().min(10).max(5_000).default(50),
  maxDelayMs: z.number().int().min(10).max(10_000).default(500),
  backoffMultiplier: z.number().min(1).max(5).default(2),
  jitter: z.boolean().default(true),
});

export const rateLimitSchema = z.object({
  ratePerSecond: z.number().min(0.1).max(100_000),
  burst: z.number().int().min(1).max(100_000),
});

export const createRouteSchema = z.object({
  name: z.string().min(3).max(64).regex(/^[a-z][a-z0-9-]*$/, 'use lowercase letters, digits and dashes'),
  pathPrefix: z.string().min(1).max(200).regex(/^\/[A-Za-z0-9/_{}.:-]*$/, 'must start with "/"'),
  targetService: z.string().min(2).max(63).regex(/^[a-z][a-z0-9-]{1,62}$/),
  methods: z.array(z.enum(httpMethods)).min(1).default(['GET', 'POST', 'PUT', 'PATCH', 'DELETE']),
  stripPrefix: z.boolean().default(false),
  rewritePath: z.string().max(200).regex(/^\//, 'must start with "/"').nullable().optional(),
  apiVersion: z.string().regex(/^v\d+$/).default('v1'),
  loadBalancer: z.enum(LOAD_BALANCERS).default('WEIGHTED_ROUND_ROBIN'),
  timeoutMs: z.number().int().min(50).max(60_000).default(5_000),
  retryPolicy: retryPolicySchema.default({ maxAttempts: 2, initialDelayMs: 50, maxDelayMs: 500, backoffMultiplier: 2, jitter: true }),
  rateLimit: rateLimitSchema.nullable().optional(),
  authRequired: z.boolean().default(true),
  requiredPermission: z.string().max(64).nullable().optional(),
  isActive: z.boolean().default(true),
});

export type CreateRouteInput = z.infer<typeof createRouteSchema>;

export const updateRouteSchema = createRouteSchema.partial().refine((value) => Object.keys(value).length > 0, {
  message: 'at least one field must be provided',
});

export interface RouteRecord {
  id: string;
  name: string;
  pathPrefix: string;
  targetService: string;
  methods: string[];
  stripPrefix: boolean;
  rewritePath: string | null;
  apiVersion: string;
  loadBalancer: LoadBalancingStrategyName;
  timeoutMs: number;
  retryPolicy: z.infer<typeof retryPolicySchema>;
  rateLimit: z.infer<typeof rateLimitSchema> | null;
  authRequired: boolean;
  requiredPermission: string | null;
  isActive: boolean;
  createdBy: string | null;
  createdAt: string;
  updatedAt: string;
}

export interface UpstreamInstance {
  id: string;
  serviceName: string;
  instanceId: string;
  baseUrl: string;
  weight: number;
  healthStatus: string;
  version: string;
}

/**
 * Gateway principal. Structurally identical to the shared NodePrincipal so
 * that eq.principal has one declaration across every Node service.
 */
export type Principal = NodePrincipal;

export const loginSchema = z.object({
  email: z.string().email().max(254),
  password: z.string().min(8).max(256),
});

export const refreshSchema = z.object({
  refreshToken: z.string().min(20).max(512),
});

export const createClientSchema = z.object({
  clientId: z.string().min(3).max(64).regex(/^[a-z0-9][a-z0-9_-]{2,63}$/),
  name: z.string().min(2).max(128),
  kind: z.enum(['EXTERNAL', 'INTERNAL']).default('EXTERNAL'),
  contactEmail: z.string().email().max(254).optional(),
  rateLimitRps: z.number().int().min(1).max(100_000).optional(),
});

export const createApiKeySchema = z.object({
  name: z.string().min(2).max(64),
  role: z.enum(ROLES).default('SERVICE'),
  scopes: z.array(z.string().max(64)).max(32).default([]),
  expiresInDays: z.number().int().min(1).max(3650).optional(),
  rateLimitRps: z.number().int().min(1).max(100_000).optional(),
  rateLimitBurst: z.number().int().min(1).max(100_000).optional(),
});

export const idempotencyHeaderSchema = z.string().min(8).max(128).regex(/^[A-Za-z0-9._:-]+$/);

/** Rewrites the incoming path according to the route configuration. */
export function resolveUpstreamPath(route: Pick<RouteRecord, 'pathPrefix' | 'stripPrefix' | 'rewritePath'>, requestPath: string, search: string): string {
  let remainder = requestPath;
  if (requestPath.startsWith(route.pathPrefix)) {
    remainder = requestPath.slice(route.pathPrefix.length) || '/';
  }
  if (!remainder.startsWith('/')) remainder = `/${remainder}`;

  let finalPath: string;
  if (route.rewritePath && route.rewritePath.length > 0) {
    finalPath = route.rewritePath.replace(/\/$/, '') + (remainder === '/' ? '' : remainder);
    if (!finalPath.startsWith('/')) finalPath = `/${finalPath}`;
  } else if (route.stripPrefix) {
    finalPath = remainder;
  } else {
    finalPath = requestPath;
  }

  return `${finalPath}${search}`;
}

/** Finds the most specific active route matching a method and path. */
export function matchRoute(routes: readonly RouteRecord[], method: string, requestPath: string): RouteRecord | undefined {
  const candidates = routes
    .filter((route) => route.isActive && route.methods.includes(method.toUpperCase()))
    .filter((route) => {
      if (route.pathPrefix === '/') return true;
      if (requestPath === route.pathPrefix) return true;
      return requestPath.startsWith(`${route.pathPrefix}/`);
    })
    .sort((a, b) => b.pathPrefix.length - a.pathPrefix.length);
  return candidates[0];
}

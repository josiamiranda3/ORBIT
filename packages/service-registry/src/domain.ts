/**
 * Service Registry — domain model and validation schemas.
 *
 * A registration is *not* a health assertion: an instance can be registered and
 * still be UNHEALTHY. Discovery only returns instances that are simultaneously
 * ACTIVE, not expired, and HEALTHY/DEGRADED — the two signals are kept distinct
 * so a stale registration can never be routed to.
 */
import { z } from 'zod';

export const HEALTH_STATUSES = ['HEALTHY', 'DEGRADED', 'UNHEALTHY', 'UNKNOWN'] as const;
export type HealthStatus = (typeof HEALTH_STATUSES)[number];

export const INSTANCE_STATUSES = ['ACTIVE', 'EXPIRED', 'DEREGISTERED'] as const;
export type InstanceStatus = (typeof INSTANCE_STATUSES)[number];

const serviceNameSchema = z
  .string()
  .min(2)
  .max(63)
  .regex(/^[a-z][a-z0-9-]{1,62}$/, 'must be lowercase alphanumeric with dashes, starting with a letter');

const instanceIdSchema = z.string().min(1).max(128).regex(/^[A-Za-z0-9._:-]+$/, 'contains invalid characters');

const metadataSchema = z
  .record(z.string(), z.union([z.string(), z.number(), z.boolean()]))
  .refine((value) => Object.keys(value).length <= 32, { message: 'metadata may contain at most 32 keys' })
  .refine(
    (value) => Object.entries(value).every(([key, item]) => key.length <= 64 && String(item).length <= 512),
    { message: 'metadata keys must be <= 64 and values <= 512 characters' },
  );

export const registerServiceSchema = z.object({
  serviceName: serviceNameSchema,
  instanceId: instanceIdSchema,
  host: z.string().min(1).max(253).regex(/^[A-Za-z0-9._:-]+$/, 'must be a hostname or IP address'),
  port: z.number().int().min(1).max(65535),
  protocol: z.enum(['http', 'https']).default('http'),
  basePath: z
    .string()
    .max(128)
    .regex(/^(\/[A-Za-z0-9._~-]*)*$/, 'must be an absolute path or empty')
    .default(''),
  version: z.string().min(1).max(32).default('1.0.0'),
  weight: z.number().int().min(1).max(1000).default(1),
  healthCheckPath: z
    .string()
    .max(128)
    .regex(/^\/[A-Za-z0-9._~/-]*$/, 'must be an absolute path')
    .default('/health'),
  ttlSeconds: z.number().int().min(5).max(600).default(45),
  metadata: metadataSchema.default({}),
  displayName: z.string().max(128).optional(),
  description: z.string().max(512).optional(),
  owner: z.string().max(128).optional(),
});

export type RegisterServiceInput = z.infer<typeof registerServiceSchema>;

export const updateInstanceSchema = z
  .object({
    weight: z.number().int().min(1).max(1000).optional(),
    version: z.string().min(1).max(32).optional(),
    metadata: metadataSchema.optional(),
    healthCheckPath: z
      .string()
      .max(128)
      .regex(/^\/[A-Za-z0-9._~/-]*$/)
      .optional(),
    ttlSeconds: z.number().int().min(5).max(600).optional(),
  })
  .refine((value) => Object.keys(value).length > 0, { message: 'at least one field must be provided' });

export const heartbeatSchema = z.object({
  status: z.enum(HEALTH_STATUSES).optional(),
  metadata: metadataSchema.optional(),
});

export const listServicesQuerySchema = z.object({
  page: z.coerce.number().int().min(1).default(1),
  pageSize: z.coerce.number().int().min(1).max(100).default(20),
  search: z.string().max(100).optional(),
  healthStatus: z.enum(HEALTH_STATUSES).optional(),
  instanceStatus: z.enum(INSTANCE_STATUSES).optional(),
  includeInstances: z
    .union([z.boolean(), z.enum(['true', 'false'])])
    .transform((value) => value === true || value === 'true')
    .default(false),
});

export const discoveryQuerySchema = z.object({
  version: z.string().max(32).optional(),
  protocol: z.enum(['http', 'https']).optional(),
  strategy: z.enum(['ROUND_ROBIN', 'WEIGHTED_ROUND_ROBIN', 'LEAST_CONNECTIONS']).optional(),
  limit: z.coerce.number().int().min(1).max(50).default(20),
});

export type DiscoveryQuery = z.infer<typeof discoveryQuerySchema>;

export interface ServiceInstanceRecord {
  id: string;
  serviceName: string;
  instanceId: string;
  host: string;
  port: number;
  protocol: 'http' | 'https';
  basePath: string;
  version: string;
  weight: number;
  healthStatus: HealthStatus;
  healthCheckedAt: string | null;
  consecutiveFailures: number;
  consecutiveSuccesses: number;
  lastLatencyMs: number | null;
  metadata: Record<string, string | number | boolean>;
  registeredAt: string;
  lastHeartbeatAt: string;
  expiresAt: string;
  status: InstanceStatus;
  healthCheckPath: string;
}

export interface ServiceRecord {
  id: string;
  name: string;
  displayName: string | null;
  description: string | null;
  owner: string | null;
  createdAt: string;
  updatedAt: string;
  instanceCount?: number;
  healthyCount?: number;
  instances?: ServiceInstanceRecord[];
}

/** Derives the fully-qualified base URL of an instance. */
export function instanceBaseUrl(instance: Pick<ServiceInstanceRecord, 'protocol' | 'host' | 'port' | 'basePath'>): string {
  const path = instance.basePath && instance.basePath !== '/' ? instance.basePath.replace(/\/$/, '') : '';
  return `${instance.protocol}://${instance.host}:${instance.port}${path}`;
}

/**
 * Health state machine for a single instance.
 *
 * Rules (documented in docs/SERVICE_REGISTRY.md):
 * - 3 consecutive failed probes        -> UNHEALTHY
 * - 1 failed probe while HEALTHY       -> DEGRADED (tolerate a single blip)
 * - 2 consecutive successful probes    -> HEALTHY (avoid flapping)
 * - A heartbeat never upgrades UNHEALTHY to HEALTHY by itself: only a real
 *   probe can do that. This is the "registration != healthy" rule.
 */
export const HEALTH_THRESHOLDS = {
  failuresToUnhealthy: 3,
  successesToHealthy: 2,
  degradedAfterSingleFailure: true,
} as const;

export function nextHealthStatus(input: {
  current: HealthStatus;
  probeOk: boolean;
  consecutiveFailures: number;
  consecutiveSuccesses: number;
}): HealthStatus {
  const { current, probeOk, consecutiveFailures, consecutiveSuccesses } = input;

  if (probeOk) {
    if (consecutiveSuccesses >= HEALTH_THRESHOLDS.successesToHealthy) return 'HEALTHY';
    return current === 'UNKNOWN' ? 'DEGRADED' : current;
  }

  if (consecutiveFailures >= HEALTH_THRESHOLDS.failuresToUnhealthy) return 'UNHEALTHY';
  if (current === 'HEALTHY' || current === 'DEGRADED' || current === 'UNKNOWN') return 'DEGRADED';
  return current;
}

export function isRoutable(instance: Pick<ServiceInstanceRecord, 'status' | 'healthStatus' | 'expiresAt'>, nowMs = Date.now()): boolean {
  if (instance.status !== 'ACTIVE') return false;
  if (instance.healthStatus !== 'HEALTHY' && instance.healthStatus !== 'DEGRADED') return false;
  return Date.parse(instance.expiresAt) > nowMs;
}

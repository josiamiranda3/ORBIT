import { z } from 'zod';

const booleanish = z
  .union([z.boolean(), z.enum(['true', 'false', '1', '0', 'yes', 'no'])])
  .transform((value) => {
    if (typeof value === 'boolean') return value;
    return value === 'true' || value === '1' || value === 'yes';
  });

const port = z.coerce.number().int().min(1).max(65535);

/**
 * Base environment contract shared by every Node process in ORBIT.
 * Each process extends this schema with its own required variables.
 */
export const baseEnvSchema = z.object({
  NODE_ENV: z.enum(['development', 'test', 'production']).default('development'),
  LOG_LEVEL: z.enum(['fatal', 'error', 'warn', 'info', 'debug', 'trace', 'silent']).default('info'),
  SERVICE_NAME: z.string().min(1),
  INSTANCE_ID: z.string().min(1).optional(),

  POSTGRES_HOST: z.string().default('localhost'),
  POSTGRES_PORT: z.coerce.number().int().default(5432),
  POSTGRES_USER: z.string().default('orbit'),
  POSTGRES_PASSWORD: z.string().default('orbit_local_password'),
  POSTGRES_DB: z.string().default('orbit'),
  ORBIT_DATABASE_URL: z.string().optional(),
  DATABASE_POOL_MAX: z.coerce.number().int().min(1).max(200).default(20),
  DATABASE_STATEMENT_TIMEOUT_MS: z.coerce.number().int().min(0).default(15000),

  REDIS_URL: z.string().default('redis://localhost:6379/0'),
  REDIS_KEY_PREFIX: z.string().default('orbit'),

  RABBITMQ_URL: z.string().default('amqp://orbit:orbit_local_password@localhost:5672/'),

  JWT_SECRET: z.string().min(16),
  JWT_ISSUER: z.string().default('orbit'),
  JWT_AUDIENCE: z.string().default('orbit-api'),
  ACCESS_TOKEN_TTL_SECONDS: z.coerce.number().int().min(30).default(900),
  REFRESH_TOKEN_TTL_SECONDS: z.coerce.number().int().min(60).default(86400),
  SERVICE_AUTH_SECRET: z.string().min(16),
  SERVICE_AUTH_MAX_SKEW_SECONDS: z.coerce.number().int().min(1).default(60),

  CORS_ORIGINS: z.string().default('*'),
  REQUEST_BODY_LIMIT: z.string().default('1mb'),
  SHUTDOWN_GRACE_MS: z.coerce.number().int().min(0).default(15000),

  OTEL_ENABLED: booleanish.default(false),
  OTEL_EXPORTER_OTLP_ENDPOINT: z.string().default('http://localhost:4318'),
  OTEL_SERVICE_NAMESPACE: z.string().default('orbit'),

  RATE_LIMIT_GLOBAL_RPS: z.coerce.number().int().min(0).default(2000),
  RATE_LIMIT_CLIENT_RPS: z.coerce.number().int().min(0).default(200),
  RATE_LIMIT_BURST: z.coerce.number().int().min(1).default(400),

  GATEWAY_PORT: port.default(8080),
  REGISTRY_PORT: port.default(8081),
  ORCHESTRATOR_PORT: port.default(8082),
  REGISTRY_URL: z.string().default('http://localhost:8081'),
  GATEWAY_URL: z.string().default('http://localhost:8080'),
  ORCHESTRATOR_URL: z.string().default('http://localhost:8082'),
});

export type BaseEnv = z.infer<typeof baseEnvSchema>;

export class ConfigurationError extends Error {
  public readonly issues: string[];

  public constructor(issues: string[]) {
    super(`Invalid configuration: ${issues.join('; ')}`);
    this.name = 'ConfigurationError';
    this.issues = issues;
  }
}

/**
 * Parses `process.env` against a schema and fails fast with an actionable
 * message. Configuration is validated once at process start so that a missing
 * secret never surfaces as a confusing runtime error in the middle of a request.
 */
export function loadConfig<TSchema extends z.ZodType>(schema: TSchema, source: NodeJS.ProcessEnv = process.env): z.infer<TSchema> {
  const parsed = schema.safeParse(source);
  if (!parsed.success) {
    const issues = parsed.error.issues.map((issue) => `${issue.path.join('.') || '(root)'}: ${issue.message}`);
    throw new ConfigurationError(issues);
  }
  const config = parsed.data as z.infer<TSchema>;
  assertProductionSecrets(config as unknown as Record<string, unknown>, source);
  return config;
}

/**
 * Secret values that ship in this repository for local development.
 *
 * They are intentionally obvious so a reviewer can recognise them, but nothing
 * stopped a service from starting in production with them — the schema only
 * enforced `min(16)`. A deployed instance would then sign tokens every attacker
 * could forge from the public source.
 */
const DEVELOPMENT_SECRET_MARKERS = ['change-me', 'dev-only', 'ci-only', 'orbit_local_password', 'example-secret'];

/**
 * Refuses to start in production with a committed development secret.
 *
 * Deliberately fails at boot rather than at first use: a service that starts
 * "successfully" and only fails on the first authentication is far more dangerous
 * than one that refuses to start.
 */
export function assertProductionSecrets(config: Record<string, unknown>, source: NodeJS.ProcessEnv = process.env): void {
  const rawEnvironment = config['NODE_ENV'];
  const environment =
    typeof rawEnvironment === 'string' ? rawEnvironment : (source['NODE_ENV'] ?? 'development');
  if (environment !== 'production') return;

  // POSTGRES_PASSWORD is intentionally excluded: it legitimately appears inside
  // resolved connection strings, and a database password is scoped to one server
  // rather than forging identities across the platform.
  const secretKeys = ['JWT_SECRET', 'SERVICE_AUTH_SECRET'];
  const offenders: string[] = [];
  for (const key of secretKeys) {
    const value = config[key];
    if (typeof value !== 'string' || value.length === 0) continue;
    const lowered = value.toLowerCase();
    if (DEVELOPMENT_SECRET_MARKERS.some((marker) => lowered.includes(marker))) {
      offenders.push(key);
    }
  }

  if (offenders.length > 0) {
    throw new ConfigurationError(
      offenders.map((key) => `${key}: refuses the committed development value in production; supply a real secret via the environment`),
    );
  }
}

/** Builds a PostgreSQL connection string from parts when no full URL is given. */
export function resolveDatabaseUrl(env: BaseEnv, explicitUrl?: string): string {
  const url = explicitUrl ?? env.ORBIT_DATABASE_URL;
  if (url && url.trim().length > 0) return url;
  const user = encodeURIComponent(env.POSTGRES_USER);
  const password = encodeURIComponent(env.POSTGRES_PASSWORD);
  return `postgresql://${user}:${password}@${env.POSTGRES_HOST}:${env.POSTGRES_PORT}/${env.POSTGRES_DB}`;
}

export function parseCorsOrigins(raw: string): string[] | '*' {
  if (raw.trim() === '*') return '*';
  return raw
    .split(',')
    .map((origin) => origin.trim())
    .filter((origin) => origin.length > 0);
}

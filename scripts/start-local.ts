/**
 * Local process supervisor for integration/demo runs.
 *
 * Starts the three Node services and the three Python services with the
 * environment from `.env`, streams their logs to `artifacts/logs/`, and shuts
 * them down in reverse order. This is a development convenience — production
 * runs the same images through Docker Compose.
 *
 * Usage: npx tsx scripts/start-local.ts [--only gateway,registry]
 */
import { spawn, type ChildProcess } from 'node:child_process';
import { mkdir, writeFile } from 'node:fs/promises';
import path from 'node:path';
import process from 'node:process';

interface ServiceSpec {
  name: string;
  command: string;
  args: string[];
  cwd: string;
  env: Record<string, string>;
  color: string;
}

const root = process.cwd();
const onlyArg = process.argv.find((arg) => arg.startsWith('--only='));
const only = onlyArg ? new Set(onlyArg.split('=')[1]?.split(',') ?? []) : undefined;

const nodeEnv = {
  NODE_ENV: 'development',
  LOG_LEVEL: process.env['LOG_LEVEL'] ?? 'info',
  POSTGRES_HOST: 'localhost',
  POSTGRES_PORT: '55432',
  POSTGRES_USER: 'orbit',
  POSTGRES_PASSWORD: 'orbit_local_password',
  POSTGRES_DB: 'orbit',
  ORBIT_DATABASE_URL: 'postgresql://orbit:orbit_local_password@localhost:55432/orbit',
  REDIS_URL: 'redis://localhost:56379/0',
  RABBITMQ_URL: 'amqp://orbit:orbit_local_password@localhost:55672/',
  JWT_SECRET: 'change-me-dev-only-jwt-secret-0000000000000000000000000000',
  JWT_ISSUER: 'orbit',
  JWT_AUDIENCE: 'orbit-api',
  SERVICE_AUTH_SECRET: 'change-me-dev-only-service-secret-00000000000000000000000',
  SERVICE_AUTH_MAX_SKEW_SECONDS: '60',
  REGISTRY_URL: 'http://localhost:18081',
  GATEWAY_URL: 'http://localhost:18080',
  ORCHESTRATOR_URL: 'http://localhost:18082',
  CORS_ORIGINS: '*',
  // Benchmark runs need headroom above the per-client default (200 rps); the
  // limiter itself is exercised by the dedicated rate-limit tests.
  RATE_LIMIT_CLIENT_RPS: process.env['BENCH_RATE_LIMIT_RPS'] ?? '200',
  RATE_LIMIT_BURST: process.env['BENCH_RATE_LIMIT_BURST'] ?? '400',
  OTEL_ENABLED: process.env['OTEL_ENABLED'] ?? 'false',
  OTEL_EXPORTER_OTLP_ENDPOINT: process.env['OTEL_EXPORTER_OTLP_ENDPOINT'] ?? 'http://localhost:4318',
};

const pythonEnv = {
  JWT_SECRET: nodeEnv.JWT_SECRET,
  JWT_ISSUER: 'orbit',
  JWT_AUDIENCE: 'orbit-api',
  SERVICE_AUTH_SECRET: nodeEnv.SERVICE_AUTH_SECRET,
  RABBITMQ_URL: nodeEnv.RABBITMQ_URL,
  LOG_LEVEL: 'INFO',
  ENVIRONMENT: 'development',
  OTEL_ENABLED: process.env['OTEL_ENABLED'] ?? 'false',
  OTEL_ENDPOINT: process.env['OTEL_EXPORTER_OTLP_ENDPOINT'] ?? 'http://localhost:4318',
  REGISTRY_URL: nodeEnv.REGISTRY_URL,
  REGISTRY_ENABLED: 'true',
  REGISTRY_HEARTBEAT_SECONDS: '10',
  REGISTRY_TTL_SECONDS: '45',
};

const python = path.join(root, '.venv', 'Scripts', 'python.exe');

const services: ServiceSpec[] = [
  {
    name: 'registry',
    command: process.execPath,
    args: [path.join(root, 'packages/service-registry/dist/instrumentation.js')],
    cwd: root,
    env: { ...nodeEnv, SERVICE_NAME: 'service-registry', REGISTRY_PORT: '18081', INSTANCE_ID: 'registry-local-1' },
    color: '\u001b[36m',
  },
  {
    name: 'orchestrator',
    command: process.execPath,
    args: [path.join(root, 'packages/orchestrator/dist/instrumentation.js')],
    cwd: root,
    env: {
      ...nodeEnv,
      SERVICE_NAME: 'orchestrator',
      ORCHESTRATOR_PORT: '18082',
      ORCHESTRATOR_INSTANCE_ID: 'orchestrator-local-1',
      ORCHESTRATOR_RECOVERY_INTERVAL_MS: '10000',
      MIGRATIONS_DIR: path.join(root, 'packages/orchestrator/migrations'),
    },
    color: '\u001b[35m',
  },
  {
    name: 'gateway',
    command: process.execPath,
    args: [path.join(root, 'packages/api-gateway/dist/instrumentation.js')],
    cwd: root,
    env: {
      ...nodeEnv,
      SERVICE_NAME: 'api-gateway',
      GATEWAY_PORT: '18080',
      INSTANCE_ID: 'gateway-local-1',
      MIGRATIONS_DIR: path.join(root, 'packages/api-gateway/migrations'),
    },
    color: '\u001b[33m',
  },
  {
    name: 'payment',
    command: python,
    args: ['-m', 'uvicorn', 'app.main:app', '--host', '0.0.0.0', '--port', '18091'],
    cwd: path.join(root, 'services/payment-service'),
    env: { ...pythonEnv, SERVICE_NAME: 'payment-service', PORT: '18091', DATABASE_URL: 'postgresql+asyncpg://orbit:orbit_local_password@localhost:55432/orbit_payment' },
    color: '\u001b[32m',
  },
  {
    name: 'inventory',
    command: python,
    args: ['-m', 'uvicorn', 'app.main:app', '--host', '0.0.0.0', '--port', '18092'],
    cwd: path.join(root, 'services/inventory-service'),
    env: { ...pythonEnv, SERVICE_NAME: 'inventory-service', PORT: '18092', DATABASE_URL: 'postgresql+asyncpg://orbit:orbit_local_password@localhost:55432/orbit_inventory' },
    color: '\u001b[34m',
  },
  {
    name: 'notification',
    command: python,
    args: ['-m', 'uvicorn', 'app.main:app', '--host', '0.0.0.0', '--port', '18093'],
    cwd: path.join(root, 'services/notification-service'),
    env: { ...pythonEnv, SERVICE_NAME: 'notification-service', PORT: '18093', DATABASE_URL: 'postgresql+asyncpg://orbit:orbit_local_password@localhost:55432/orbit_notification' },
    color: '\u001b[31m',
  },
];

const logsDir = path.join(root, 'artifacts', 'logs');
const children: ChildProcess[] = [];

async function main(): Promise<void> {
  await mkdir(logsDir, { recursive: true });
  const selected = services.filter((service) => !only || only.has(service.name));

  for (const spec of selected) {
    const env = {
      ...process.env,
      ...spec.env,
      PYTHONPATH: `${path.join(root, 'services/shared')}${path.delimiter}${spec.cwd}${path.delimiter}${process.env['PYTHONPATH'] ?? ''}`,
      PYTHONUNBUFFERED: '1',
    };

    const child = spawn(spec.command, spec.args, { cwd: spec.cwd, env, stdio: ['ignore', 'pipe', 'pipe'] });
    children.push(child);

    const logFile = path.join(logsDir, `${spec.name}.log`);
    await writeFile(logFile, `# ${spec.name} started ${new Date().toISOString()}\n`).catch(() => undefined);

    const prefix = `${spec.color}[${spec.name}]\u001b[0m `;
    let logStream = '';
    const handle = (chunk: Buffer, stream: 'stdout' | 'stderr'): void => {
      const text = chunk.toString('utf8');
      logStream += text;
      for (const line of text.split('\n')) {
        if (line.trim().length === 0) continue;
        process.stdout.write(`${prefix}${stream === 'stderr' ? '\u001b[31m' : ''}${line}\u001b[0m\n`);
      }
      void writeFile(logFile, `${logStream}`, { flag: 'a' }).catch(() => undefined);
    };

    child.stdout?.on('data', (chunk: Buffer) => handle(chunk, 'stdout'));
    child.stderr?.on('data', (chunk: Buffer) => handle(chunk, 'stderr'));
    child.on('exit', (code, signal) => {
      process.stdout.write(`${prefix}exited code=${code ?? 'null'} signal=${signal ?? 'null'}\n`);
    });

    process.stdout.write(`${prefix}started (pid ${child.pid ?? '?'})\n`);
  }

  const shutdown = (): void => {
    for (const child of children) {
      if (!child.killed) child.kill('SIGTERM');
    }
    setTimeout(() => {
      for (const child of children) if (!child.killed) child.kill('SIGKILL');
      process.exit(0);
    }, 5000).unref();
  };

  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
  process.on('exit', shutdown);
}

void main();

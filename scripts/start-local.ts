
/**
 * Local process supervisor for integration/demo runs.
 *
 * Starts the three Node services and the three Python services with a
 * consistent environment, streams logs to artifacts/logs/, and shuts
 * them down in reverse order.
 *
 * Usage:
 *   npx tsx scripts/start-local.ts
 *   npx tsx scripts/start-local.ts --only=gateway,registry
 *   ORBIT_PYTHON=/custom/path/python npx tsx scripts/start-local.ts
 */
import { spawn, type ChildProcess } from 'node:child_process';
import { existsSync } from 'node:fs';
import { mkdir, writeFile } from 'node:fs/promises';
import path from 'node:path';
import process from 'node:process';
import { DEV_JWT_SECRET, DEV_SERVICE_AUTH_SECRET } from './dev-credentials.js';

interface ServiceSpec {
  name: string;
  command: string;
  args: string[];
  cwd: string;
  env: Record<string, string>;
  color: string;
}

const root = process.cwd();

const onlyIndex = process.argv.findIndex((arg) => arg === '--only');
const onlyEqualsArg = process.argv.find((arg) => arg.startsWith('--only='));
const onlyValue =
  onlyEqualsArg?.slice('--only='.length) ??
  (onlyIndex >= 0 ? process.argv[onlyIndex + 1] : undefined);

const only = onlyValue
  ? new Set(onlyValue.split(',').map((name) => name.trim()).filter(Boolean))
  : undefined;

// Critical: all processes must use the same secrets as seed-demo.ts.
const jwtSecret = process.env['JWT_SECRET'] ?? DEV_JWT_SECRET;
const serviceAuthSecret =
  process.env['SERVICE_AUTH_SECRET'] ?? DEV_SERVICE_AUTH_SECRET;

const nodeEnv: Record<string, string> = {
  NODE_ENV: process.env['NODE_ENV'] ?? 'development',
  LOG_LEVEL: process.env['LOG_LEVEL'] ?? 'info',

  POSTGRES_HOST: 'localhost',
  POSTGRES_PORT: '55432',
  POSTGRES_USER: 'orbit',
  POSTGRES_PASSWORD: 'orbit_local_password',
  POSTGRES_DB: 'orbit',
  ORBIT_DATABASE_URL:
    process.env['ORBIT_DATABASE_URL'] ??
    'postgresql://orbit:orbit_local_password@localhost:55432/orbit',

  REDIS_URL: process.env['REDIS_URL'] ?? 'redis://localhost:56379/0',
  RABBITMQ_URL:
    process.env['RABBITMQ_URL'] ??
    'amqp://orbit:orbit_local_password@localhost:55672/',

  JWT_SECRET: jwtSecret,
  JWT_ISSUER: process.env['JWT_ISSUER'] ?? 'orbit',
  JWT_AUDIENCE: process.env['JWT_AUDIENCE'] ?? 'orbit-api',

  SERVICE_AUTH_SECRET: serviceAuthSecret,
  SERVICE_AUTH_MAX_SKEW_SECONDS:
    process.env['SERVICE_AUTH_MAX_SKEW_SECONDS'] ?? '60',

  REGISTRY_URL: process.env['REGISTRY_URL'] ?? 'http://localhost:18081',
  GATEWAY_URL: process.env['GATEWAY_URL'] ?? 'http://localhost:18080',
  ORCHESTRATOR_URL:
    process.env['ORCHESTRATOR_URL'] ?? 'http://localhost:18082',

  CORS_ORIGINS: process.env['CORS_ORIGINS'] ?? '*',

  RATE_LIMIT_CLIENT_RPS:
    process.env['BENCH_RATE_LIMIT_RPS'] ?? '200',
  RATE_LIMIT_BURST:
    process.env['BENCH_RATE_LIMIT_BURST'] ?? '400',

  OTEL_ENABLED: process.env['OTEL_ENABLED'] ?? 'false',
  OTEL_EXPORTER_OTLP_ENDPOINT:
    process.env['OTEL_EXPORTER_OTLP_ENDPOINT'] ?? 'http://localhost:4318',
};

const pythonEnv: Record<string, string> = {
  JWT_SECRET: nodeEnv['JWT_SECRET']!,
  JWT_ISSUER: nodeEnv['JWT_ISSUER']!,
  JWT_AUDIENCE: nodeEnv['JWT_AUDIENCE']!,
  SERVICE_AUTH_SECRET: nodeEnv['SERVICE_AUTH_SECRET']!,

  RABBITMQ_URL: nodeEnv['RABBITMQ_URL']!,
  LOG_LEVEL: 'INFO',
  ENVIRONMENT: process.env['ENVIRONMENT'] ?? 'development',

  OTEL_ENABLED: nodeEnv['OTEL_ENABLED']!,
  OTEL_ENDPOINT: nodeEnv['OTEL_EXPORTER_OTLP_ENDPOINT']!,

  REGISTRY_URL: nodeEnv['REGISTRY_URL']!,
  REGISTRY_ENABLED: 'true',
  REGISTRY_HEARTBEAT_SECONDS: '10',
  REGISTRY_TTL_SECONDS: '45',
};

/**
 * Resolve Python for Windows and Unix.
 *
 * Priority:
 * 1. ORBIT_PYTHON
 * 2. Repository virtual environment
 * 3. System Python
 */
const windowsPython = path.join(root, '.venv', 'Scripts', 'python.exe');
const unixPython = path.join(root, '.venv', 'bin', 'python');

const configuredPython = process.env['ORBIT_PYTHON'];
const virtualenvPython =
  process.platform === 'win32' ? windowsPython : unixPython;

let python: string;
let pythonPrefixArgs: string[] = [];

if (configuredPython) {
  python = configuredPython;
} else if (existsSync(virtualenvPython)) {
  python = virtualenvPython;
} else if (process.platform === 'win32') {
  python = 'py';
  pythonPrefixArgs = ['-3'];
} else {
  python = 'python3';
}

process.stdout.write(`[supervisor] Python executable: ${python}\n`);
process.stdout.write(
  `[supervisor] Environment: ${nodeEnv['NODE_ENV']}\n`,
);
process.stdout.write(
  `[supervisor] OpenTelemetry: ${nodeEnv['OTEL_ENABLED']}\n`,
);

const services: ServiceSpec[] = [
  {
    name: 'registry',
    command: process.execPath,
    args: [path.join(root, 'packages/service-registry/dist/instrumentation.js')],
    cwd: root,
    env: {
      ...nodeEnv,
      SERVICE_NAME: 'service-registry',
      REGISTRY_PORT: '18081',
      INSTANCE_ID: 'registry-local-1',
    },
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
    args: [
      ...pythonPrefixArgs,
      '-m', 'uvicorn', 'app.main:app',
      '--host', '0.0.0.0',
      '--port', '18091',
    ],
    cwd: path.join(root, 'services/payment-service'),
    env: {
      ...pythonEnv,
      SERVICE_NAME: 'payment-service',
      INSTANCE_ID: 'payment-local-1',
      PORT: '18091',
      DATABASE_URL:
        'postgresql+asyncpg://orbit:orbit_local_password@localhost:55432/orbit_payment',
    },
    color: '\u001b[32m',
  },
  {
    name: 'inventory',
    command: python,
    args: [
      ...pythonPrefixArgs,
      '-m', 'uvicorn', 'app.main:app',
      '--host', '0.0.0.0',
      '--port', '18092',
    ],
    cwd: path.join(root, 'services/inventory-service'),
    env: {
      ...pythonEnv,
      SERVICE_NAME: 'inventory-service',
      INSTANCE_ID: 'inventory-local-1',
      PORT: '18092',
      DATABASE_URL:
        'postgresql+asyncpg://orbit:orbit_local_password@localhost:55432/orbit_inventory',
    },
    color: '\u001b[34m',
  },
  {
    name: 'notification',
    command: python,
    args: [
      ...pythonPrefixArgs,
      '-m', 'uvicorn', 'app.main:app',
      '--host', '0.0.0.0',
      '--port', '18093',
    ],
    cwd: path.join(root, 'services/notification-service'),
    env: {
      ...pythonEnv,
      SERVICE_NAME: 'notification-service',
      INSTANCE_ID: 'notification-local-1',
      PORT: '18093',
      DATABASE_URL:
        'postgresql+asyncpg://orbit:orbit_local_password@localhost:55432/orbit_notification',
    },
    color: '\u001b[31m',
  },
];

const logsDir = path.join(root, 'artifacts', 'logs');
const children: ChildProcess[] = [];
let shuttingDown = false;

async function main(): Promise<void> {
  await mkdir(logsDir, { recursive: true });

  const selected = services.filter(
    (service) => !only || only.has(service.name),
  );

  if (selected.length === 0) {
    throw new Error(
      `No services selected. Available: ${services.map((service) => service.name).join(', ')}`,
    );
  }

  if (only) {
    const unknown = [...only].filter(
      (name) => !services.some((service) => service.name === name),
    );

    if (unknown.length > 0) {
      throw new Error(`Unknown service(s): ${unknown.join(', ')}`);
    }
  }

  for (const spec of selected) {
    const env: NodeJS.ProcessEnv = {
      ...process.env,
      ...spec.env,
      PYTHONPATH: [
        path.join(root, 'services/shared'),
        spec.cwd,
        process.env['PYTHONPATH'] ?? '',
      ].filter(Boolean).join(path.delimiter),
      PYTHONUNBUFFERED: '1',
    };

    const child = spawn(spec.command, spec.args, {
      cwd: spec.cwd,
      env,
      stdio: ['ignore', 'pipe', 'pipe'],
      windowsHide: true,
    });

    children.push(child);

    const logFile = path.join(logsDir, `${spec.name}.log`);
    await writeFile(
      logFile,
      `# ${spec.name} started ${new Date().toISOString()}\n`,
    );

    const prefix = `${spec.color}[${spec.name}]\u001b[0m `;

    const handle = (chunk: Buffer, stream: 'stdout' | 'stderr'): void => {
      const output = chunk.toString('utf8');

      for (const line of output.split('\n')) {
        if (!line.trim()) continue;

        const errorColor = stream === 'stderr' ? '\u001b[31m' : '';
        process.stdout.write(`${prefix}${errorColor}${line}\u001b[0m\n`);
      }

      void writeFile(logFile, output, { flag: 'a' }).catch((error: unknown) => {
        process.stderr.write(
          `[supervisor] Could not write ${spec.name} log: ${String(error)}\n`,
        );
      });
    };

    child.stdout?.on('data', (chunk: Buffer) => handle(chunk, 'stdout'));
    child.stderr?.on('data', (chunk: Buffer) => handle(chunk, 'stderr'));

    child.on('error', (error: Error) => {
      process.stderr.write(
        `${prefix}failed to start: ${error.message}\n`,
      );
    });

    child.on('exit', (code, signal) => {
      process.stdout.write(
        `${prefix}exited code=${code ?? 'null'} signal=${signal ?? 'null'}\n`,
      );
    });

    process.stdout.write(
      `${prefix}started (pid ${child.pid ?? '?'})\n`,
    );
  }

  const shutdown = (): void => {
    if (shuttingDown) return;
    shuttingDown = true;

    process.stdout.write(
      '\n[supervisor] Shutting down services in reverse order...\n',
    );

    for (const child of [...children].reverse()) {
      if (child.exitCode === null && child.signalCode === null) {
        child.kill('SIGTERM');
      }
    }

    const forceKill = setTimeout(() => {
      for (const child of [...children].reverse()) {
        if (child.exitCode === null && child.signalCode === null) {
          child.kill('SIGKILL');
        }
      }
      process.exit(0);
    }, 5000);

    forceKill.unref();
  };

  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
}

main().catch((error: unknown) => {
  process.stderr.write(
    `[supervisor] Fatal error: ${error instanceof Error ? error.stack ?? error.message : String(error)}\n`,
  );
  process.exitCode = 1;
});

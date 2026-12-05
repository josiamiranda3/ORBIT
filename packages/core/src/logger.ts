import pino, { type Logger, type LoggerOptions } from 'pino';
import { getContext } from './context.js';

const REDACT_PATHS = [
  'req.headers.authorization',
  'req.headers.cookie',
  'req.headers["x-api-key"]',
  'req.headers["x-service-auth"]',
  'res.headers["set-cookie"]',
  'password',
  'newPassword',
  'currentPassword',
  'token',
  'accessToken',
  'refreshToken',
  'apiKey',
  'secret',
  '*.password',
  '*.token',
  '*.secret',
  '*.apiKey',
];

export interface LoggerConfig {
  serviceName: string;
  instanceId: string;
  level: string;
  pretty?: boolean;
}

/**
 * Builds the structured JSON logger mandated by the observability contract.
 * Every record carries service identity and, when inside a request scope, the
 * request/correlation/trace identifiers.
 */
export function createLogger(config: LoggerConfig): Logger {
  const options: LoggerOptions = {
    level: config.level,
    base: {
      service: config.serviceName,
      instance_id: config.instanceId,
    },
    timestamp: pino.stdTimeFunctions.isoTime,
    redact: { paths: REDACT_PATHS, censor: '[REDACTED]' },
    formatters: {
      level: (label) => ({ level: label }),
    },
    mixin() {
      const context = getContext();
      if (!context) return {};
      return {
        request_id: context.requestId,
        correlation_id: context.correlationId,
        trace_id: context.traceId,
        operation: context.route,
      };
    },
  };

  if (config.pretty) {
    try {
      // `pino-pretty` is a development-only dependency. Production images do not
      // ship it, so a missing transport must degrade to structured JSON instead
      // of preventing the process from starting.
      return pino({
        ...options,
        transport: {
          target: 'pino-pretty',
          options: { colorize: true, translateTime: 'SYS:standard', ignore: 'pid,hostname' },
        },
      });
    } catch {
      return pino(options);
    }
  }

  return pino(options);
}

/** Serialises an Error (and its cause chain) into a log-safe object. */
export function errorToLog(error: unknown): Record<string, unknown> {
  if (!(error instanceof Error)) return { error_message: String(error) };
  const result: Record<string, unknown> = {
    error_name: error.name,
    error_message: error.message,
    error_stack: error.stack,
  };
  const withCode = error as Error & { code?: string; failureClass?: string; details?: unknown };
  if (withCode.code) result['error_code'] = withCode.code;
  if (withCode.failureClass) result['failure_class'] = withCode.failureClass;
  if (withCode.details !== undefined) result['error_details'] = withCode.details;
  if (error.cause) result['cause'] = errorToLog(error.cause);
  return result;
}

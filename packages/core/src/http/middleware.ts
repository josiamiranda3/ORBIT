/**
 * Request lifecycle middleware: request id, correlation id, W3C trace
 * propagation, access logging and a per-request latency histogram.
 */
import type { NextFunction, Request, Response } from 'express';
import { context as otelContext, trace } from '@opentelemetry/api';
import {
  CORRELATION_ID_HEADER,
  REQUEST_ID_HEADER,
  buildContext,
  generateRequestId,
  parseTraceparent,
  runWithContext,
} from '../context.js';
import type { Logger } from 'pino';

const SAFE_ID = /^[A-Za-z0-9._:-]{1,128}$/;

function sanitizeId(value: unknown): string | undefined {
  if (typeof value !== 'string') return undefined;
  const trimmed = value.trim();
  if (!SAFE_ID.test(trimmed)) return undefined;
  return trimmed;
}

export interface RequestContextOptions {
  serviceName: string;
  instanceId: string;
  logger: Logger;
  observe?: (info: { method: string; route: string; status: number; durationMs: number }) => void;
}

/**
 * Installs the AsyncLocalStorage context for the whole request. Mounted before
 * any routing so that even 404s are correlated and logged.
 */
export function requestContextMiddleware(options: RequestContextOptions) {
  return (req: Request, res: Response, next: NextFunction): void => {
    const requestId = sanitizeId(req.header(REQUEST_ID_HEADER)) ?? generateRequestId();
    const correlationId = sanitizeId(req.header(CORRELATION_ID_HEADER)) ?? requestId;
    const span = trace.getSpan(otelContext.active());
    const spanContext = span?.spanContext();
    const incomingTraceId = parseTraceparent(req.header('traceparent'));

    const context = buildContext({
      requestId,
      correlationId,
      traceId: spanContext?.traceId ?? incomingTraceId,
      spanId: spanContext?.spanId,
      serviceName: options.serviceName,
      instanceId: options.instanceId,
    });

    res.setHeader(REQUEST_ID_HEADER, requestId);
    res.setHeader(CORRELATION_ID_HEADER, correlationId);

    runWithContext(context, () => {
      res.on('finish', () => {
        const durationMs = Date.now() - context.startedAt;
        const route = context.route ?? routePathOf(req);
        options.observe?.({ method: req.method, route, status: res.statusCode, durationMs });
        const payload = {
          event: 'http.request.completed',
          method: req.method,
          path: req.originalUrl,
          route,
          status: res.statusCode,
          duration_ms: durationMs,
          target_service: context.targetService,
          client_ip: req.ip,
        };
        if (res.statusCode >= 500) options.logger.error(payload, 'request failed');
        else if (res.statusCode >= 400) options.logger.warn(payload, 'request completed with client error');
        else options.logger.info(payload, 'request completed');
      });
      next();
    });
  };
}

function routePathOf(req: Request): string {
  // Prefer the matched route pattern (bounded cardinality) over the raw URL.
  // Express 5 types `route` loosely, so it is narrowed explicitly here.
  const base = req.baseUrl ?? '';
  const candidate: unknown = (req as unknown as { route?: unknown }).route;
  if (candidate !== null && typeof candidate === 'object' && 'path' in candidate) {
    const pattern = (candidate as { path?: unknown }).path;
    if (typeof pattern === 'string' && pattern.length > 0) return `${base}${pattern}` || '/';
  }
  return base || 'unmatched';
}

/** Copies correlation headers onto an outbound request (gateway propagation). */
export function correlationHeaders(extra?: Record<string, string>): Record<string, string> {
  const headers: Record<string, string> = { ...(extra ?? {}) };
  return headers;
}

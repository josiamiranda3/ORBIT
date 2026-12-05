/**
 * Uniform HTTP envelope.
 *
 * Success:  { data, meta? }
 * Error:    { error: { code, message, details? }, meta: { requestId, correlationId, timestamp } }
 *
 * Every response carries the request/correlation identifiers in `meta` so that
 * a client can quote them when opening an incident.
 */
import type { Response } from 'express';
import { getContext } from '../context.js';
import { AppError, toAppError, ValidationError } from '../errors.js';

export interface PaginationMeta {
  page: number;
  pageSize: number;
  total: number;
  totalPages: number;
  hasNext: boolean;
  hasPrevious: boolean;
}

export interface ResponseMeta {
  requestId?: string;
  correlationId?: string;
  timestamp: string;
  pagination?: PaginationMeta;
  [key: string]: unknown;
}

export interface PaginationQuery {
  page: number;
  pageSize: number;
  offset: number;
}

export const DEFAULT_PAGE_SIZE = 20;
export const MAX_PAGE_SIZE = 100;

/** Parses `page`/`pageSize` query parameters into a bounded pagination object. */
export function parsePagination(query: { page?: unknown; pageSize?: unknown; limit?: unknown }): PaginationQuery {
  const rawPage = Number(query.page ?? 1);
  const rawSizeRaw = query.pageSize ?? query.limit ?? DEFAULT_PAGE_SIZE;
  const rawSize = Number(rawSizeRaw);

  if (!Number.isFinite(rawPage) || rawPage < 1) throw new ValidationError('Query parameter "page" must be a positive integer');
  if (!Number.isFinite(rawSize) || rawSize < 1) throw new ValidationError('Query parameter "pageSize" must be a positive integer');

  const page = Math.floor(rawPage);
  const pageSize = Math.min(MAX_PAGE_SIZE, Math.floor(rawSize));
  return { page, pageSize, offset: (page - 1) * pageSize };
}

export function buildPaginationMeta(page: number, pageSize: number, total: number): PaginationMeta {
  const totalPages = pageSize > 0 ? Math.ceil(total / pageSize) : 0;
  return {
    page,
    pageSize,
    total,
    totalPages,
    hasNext: page < totalPages,
    hasPrevious: page > 1 && total > 0,
  };
}

function currentMeta(extra?: Record<string, unknown>): ResponseMeta {
  const context = getContext();
  return {
    requestId: context?.requestId,
    correlationId: context?.correlationId,
    timestamp: new Date().toISOString(),
    ...extra,
  };
}

export function sendSuccess<T>(res: Response, data: T, status = 200, meta?: Record<string, unknown>): void {
  res.status(status).json({ data, meta: currentMeta(meta) });
}

export function sendCreated<T>(res: Response, data: T, location?: string): void {
  if (location) res.setHeader('Location', location);
  sendSuccess(res, data, 201);
}

export function sendPaginated<T>(res: Response, items: T[], pagination: PaginationMeta): void {
  sendSuccess(res, items, 200, { pagination });
}

export function sendNoContent(res: Response): void {
  res.status(204).end();
}

/**
 * Central error handler. Guarantees that no stack trace, database error text or
 * secret ever reaches the client, while the full detail is logged.
 */
export function errorHandler(logger: { error: (obj: Record<string, unknown>, msg?: string) => void; warn: (obj: Record<string, unknown>, msg?: string) => void }) {
  return (error: unknown, _req: unknown, res: Response, next: (err?: unknown) => void): void => {
    if (res.headersSent) {
      next(error);
      return;
    }

    const appError = toAppError(error);
    const context = getContext();

    const logPayload = {
      event: 'http.request.failed',
      status: appError.status,
      error_code: appError.code,
      failure_class: appError.failureClass,
      retryable: appError.retryable,
      method: (res.req as { method?: string } | undefined)?.method,
      path: (res.req as { originalUrl?: string } | undefined)?.originalUrl,
      duration_ms: context ? Date.now() - context.startedAt : undefined,
      err: error instanceof Error ? error : undefined,
    };

    if (appError.status >= 500) logger.error(logPayload, appError.message);
    else logger.warn(logPayload, appError.message);

    if (appError.headers) {
      for (const [header, value] of Object.entries(appError.headers)) res.setHeader(header, value);
    }

    const body: Record<string, unknown> = {
      error: {
        code: appError.code,
        message: appError.status >= 500 && appError.failureClass === 'INTERNAL' ? 'Internal server error' : appError.message,
        ...(appError.details === undefined ? {} : { details: appError.details }),
      },
      meta: currentMeta(),
    };

    res.status(appError.status).json(body);
  };
}

export function notFoundHandler() {
  return (_req: unknown, res: Response): void => {
    res.status(404).json({
      error: { code: 'ROUTE_NOT_FOUND', message: 'The requested endpoint does not exist' },
      meta: currentMeta(),
    });
  };
}

/**
 * Wraps an async express handler so rejected promises reach the error handler.
 *
 * Express 5 already forwards rejected promises, but wrapping explicitly keeps
 * the behaviour identical under Express 4 and makes the intent visible.
 * `Handler` is generic over the concrete handler type so route handlers keep
 * their inferred `(req, res)` signatures.
 */
export function asyncHandler<Req, Res, THandler extends (req: Req, res: Res, next: (err?: unknown) => void) => Promise<unknown>>(
  handler: THandler,
): (req: Req, res: Res, next: (err?: unknown) => void) => Promise<void> {
  const wrapped = (req: Req, res: Res, next: (err?: unknown) => void): Promise<void> =>
    handler(req, res, next)
      .then(() => undefined)
      .catch((error: unknown) => {
        next(error);
      });
  return wrapped;
}

export { AppError };

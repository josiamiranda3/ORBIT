/**
 * Error taxonomy for ORBIT.
 *
 * Every domain failure carries a stable machine-readable `code`, an HTTP status
 * and an explicit `retryable` classification. The resilience layer (circuit
 * breaker, retry engine) and the saga orchestrator both branch on these
 * classifications instead of inspecting message strings.
 */

export type FailureClass =
  | 'VALIDATION'
  | 'AUTHENTICATION'
  | 'AUTHORIZATION'
  | 'NOT_FOUND'
  | 'CONFLICT'
  | 'RATE_LIMITED'
  | 'TRANSIENT'
  | 'TIMEOUT'
  | 'PERMANENT'
  | 'INFRASTRUCTURE'
  | 'INTERNAL';

export interface AppErrorOptions {
  code?: string;
  details?: unknown;
  cause?: unknown;
  retryable?: boolean;
  failureClass?: FailureClass;
  headers?: Record<string, string>;
}

export class AppError extends Error {
  public readonly status: number;
  public readonly code: string;
  public readonly details: unknown;
  public readonly retryable: boolean;
  public readonly failureClass: FailureClass;
  public readonly headers: Record<string, string> | undefined;

  public constructor(status: number, message: string, options: AppErrorOptions = {}) {
    super(message, options.cause === undefined ? undefined : { cause: options.cause });
    this.name = 'AppError';
    this.status = status;
    this.code = options.code ?? defaultCodeForStatus(status);
    this.details = options.details;
    this.failureClass = options.failureClass ?? defaultFailureClassForStatus(status);
    this.retryable = options.retryable ?? isRetryableClass(this.failureClass);
    this.headers = options.headers;
  }

  public toJSON(): Record<string, unknown> {
    return {
      code: this.code,
      message: this.message,
      ...(this.details === undefined ? {} : { details: this.details }),
    };
  }
}

export class ValidationError extends AppError {
  public constructor(message = 'Request validation failed', details?: unknown) {
    super(400, message, { code: 'VALIDATION_ERROR', details, failureClass: 'VALIDATION' });
    this.name = 'ValidationError';
  }
}

export class AuthenticationError extends AppError {
  public constructor(message = 'Authentication required', code = 'UNAUTHENTICATED') {
    super(401, message, { code, failureClass: 'AUTHENTICATION', headers: { 'WWW-Authenticate': 'Bearer' } });
    this.name = 'AuthenticationError';
  }
}

export class AuthorizationError extends AppError {
  public constructor(message = 'Insufficient permissions', details?: unknown) {
    super(403, message, { code: 'FORBIDDEN', details, failureClass: 'AUTHORIZATION' });
    this.name = 'AuthorizationError';
  }
}

export class NotFoundError extends AppError {
  public constructor(resource = 'Resource', code = 'NOT_FOUND') {
    super(404, `${resource} not found`, { code, failureClass: 'NOT_FOUND' });
    this.name = 'NotFoundError';
  }
}

export class ConflictError extends AppError {
  public constructor(message: string, code = 'CONFLICT', details?: unknown) {
    super(409, message, { code, details, failureClass: 'CONFLICT' });
    this.name = 'ConflictError';
  }
}

export class RateLimitError extends AppError {
  public constructor(message = 'Rate limit exceeded', retryAfterSeconds = 1) {
    super(429, message, {
      code: 'RATE_LIMITED',
      failureClass: 'RATE_LIMITED',
      retryable: true,
      headers: { 'Retry-After': String(Math.max(1, Math.ceil(retryAfterSeconds))) },
    });
    this.name = 'RateLimitError';
  }
}

export class TimeoutError extends AppError {
  public constructor(message = 'Upstream request timed out', details?: unknown) {
    super(504, message, { code: 'UPSTREAM_TIMEOUT', details, failureClass: 'TIMEOUT', retryable: true });
    this.name = 'TimeoutError';
  }
}

export class UpstreamError extends AppError {
  public constructor(message = 'Upstream service unavailable', details?: unknown) {
    super(502, message, { code: 'UPSTREAM_UNAVAILABLE', details, failureClass: 'INFRASTRUCTURE', retryable: true });
    this.name = 'UpstreamError';
  }
}

export class CircuitOpenError extends AppError {
  public constructor(target: string, retryAfterSeconds = 1) {
    super(503, `Circuit breaker open for ${target}`, {
      code: 'CIRCUIT_OPEN',
      failureClass: 'TRANSIENT',
      retryable: true,
      details: { target, retryAfterSeconds },
      headers: { 'Retry-After': String(Math.max(1, Math.ceil(retryAfterSeconds))) },
    });
    this.name = 'CircuitOpenError';
  }
}

export class InternalError extends AppError {
  public constructor(message = 'Internal server error', cause?: unknown) {
    super(500, message, { code: 'INTERNAL_ERROR', failureClass: 'INTERNAL', cause });
    this.name = 'InternalError';
  }
}

export class DependencyUnavailableError extends AppError {
  public constructor(dependency: string, cause?: unknown) {
    super(503, `Dependency unavailable: ${dependency}`, {
      code: 'DEPENDENCY_UNAVAILABLE',
      details: { dependency },
      failureClass: 'INFRASTRUCTURE',
      retryable: true,
      cause,
    });
    this.name = 'DependencyUnavailableError';
  }
}

export function isRetryableClass(failureClass: FailureClass): boolean {
  return failureClass === 'TRANSIENT' || failureClass === 'TIMEOUT' || failureClass === 'INFRASTRUCTURE';
}

function defaultCodeForStatus(status: number): string {
  switch (status) {
    case 400:
      return 'BAD_REQUEST';
    case 401:
      return 'UNAUTHENTICATED';
    case 403:
      return 'FORBIDDEN';
    case 404:
      return 'NOT_FOUND';
    case 409:
      return 'CONFLICT';
    case 429:
      return 'RATE_LIMITED';
    case 502:
      return 'UPSTREAM_UNAVAILABLE';
    case 503:
      return 'SERVICE_UNAVAILABLE';
    case 504:
      return 'UPSTREAM_TIMEOUT';
    default:
      return status >= 500 ? 'INTERNAL_ERROR' : 'ERROR';
  }
}

function defaultFailureClassForStatus(status: number): FailureClass {
  if (status === 400 || status === 422) return 'VALIDATION';
  if (status === 401) return 'AUTHENTICATION';
  if (status === 403) return 'AUTHORIZATION';
  if (status === 404) return 'NOT_FOUND';
  if (status === 409) return 'CONFLICT';
  if (status === 429) return 'RATE_LIMITED';
  if (status === 504) return 'TIMEOUT';
  if (status === 502 || status === 503) return 'INFRASTRUCTURE';
  return 'INTERNAL';
}

/** Maps a thrown value to an HTTP status for the error middleware. */
export function toAppError(error: unknown): AppError {
  if (error instanceof AppError) return error;
  if (error instanceof Error) {
    const code = (error as NodeJS.ErrnoException).code;
    if (code === 'ECONNREFUSED' || code === 'ENOTFOUND' || code === 'EAI_AGAIN') {
      return new UpstreamError('Upstream service unreachable', { code });
    }
    if (error.name === 'AbortError' || code === 'UND_ERR_CONNECT_TIMEOUT' || error.name === 'TimeoutError') {
      return new TimeoutError('Upstream request timed out');
    }
    if (error.name === 'SyntaxError' && 'body' in error) {
      return new ValidationError('Malformed JSON body');
    }
    return new InternalError('Internal server error', error);
  }
  return new InternalError('Internal server error', error);
}

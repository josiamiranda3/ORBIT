/**
 * Retry engine with exponential backoff and full jitter.
 *
 * Rules encoded here (see docs/FAULT_TOLERANCE.md):
 * - Only retryable failures are retried. The classifier consults the error's
 *   `failureClass`/`retryable` flags, so validation and auth errors never loop.
 * - Jitter is "equal jitter" (half deterministic, half random) which avoids
 *   thundering herds while keeping a predictable lower bound.
 * - `maxElapsedMs` bounds the total time spent, which matters for gateway
 *   request budgets.
 */

import { TimeoutError } from '../errors.js';

export interface RetryPolicy {
  maxAttempts: number;
  initialDelayMs: number;
  maxDelayMs: number;
  backoffMultiplier: number;
  jitter: boolean;
  maxElapsedMs: number;
  retryOn?: (error: unknown) => boolean;
}

export const DEFAULT_RETRY_POLICY: RetryPolicy = {
  maxAttempts: 3,
  initialDelayMs: 100,
  maxDelayMs: 2_000,
  backoffMultiplier: 2,
  jitter: true,
  maxElapsedMs: 10_000,
};

export class RetryExhaustedError extends Error {
  public readonly attempts: number;
  public readonly lastError: unknown;

  public constructor(attempts: number, lastError: unknown) {
    super(`Retry exhausted after ${attempts} attempt(s)`);
    this.name = 'RetryExhaustedError';
    this.attempts = attempts;
    this.lastError = lastError;
  }
}

export interface RetryOptions extends Partial<RetryPolicy> {
  onRetry?: (info: { attempt: number; delayMs: number; error: unknown }) => void;
  sleep?: (ms: number) => Promise<void>;
  random?: () => number;
}

export function defaultRetryable(error: unknown): boolean {
  if (!error || typeof error !== 'object') return false;
  const candidate = error as { retryable?: unknown; failureClass?: unknown; status?: unknown };
  if (typeof candidate.retryable === 'boolean') return candidate.retryable;
  if (typeof candidate.status === 'number') {
    return candidate.status >= 500 || candidate.status === 429 || candidate.status === 408;
  }
  return false;
}

/** Computes the delay before `attempt` (1-based) using exponential backoff. */
export function computeBackoffDelay(attempt: number, policy: Pick<RetryPolicy, 'initialDelayMs' | 'maxDelayMs' | 'backoffMultiplier' | 'jitter'>, random: () => number = Math.random): number {
  const exponential = policy.initialDelayMs * Math.pow(policy.backoffMultiplier, Math.max(0, attempt - 1));
  const capped = Math.min(exponential, policy.maxDelayMs);
  if (!policy.jitter) return Math.round(capped);
  // Equal jitter: [capped/2, capped]
  const half = capped / 2;
  return Math.round(half + random() * half);
}

export async function retry<T>(operation: (attempt: number) => Promise<T>, options: RetryOptions = {}): Promise<T> {
  const policy: RetryPolicy = { ...DEFAULT_RETRY_POLICY, ...options };
  const shouldRetry = options.retryOn ?? defaultRetryable;
  const sleep = options.sleep ?? ((ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms)));
  const random = options.random ?? Math.random;
  const startedAt = Date.now();

  let attempt = 0;
  let lastError: unknown;

  while (attempt < policy.maxAttempts) {
    attempt += 1;
    try {
      return await operation(attempt);
    } catch (error) {
      lastError = error;
      const elapsed = Date.now() - startedAt;
      const canRetry = attempt < policy.maxAttempts && shouldRetry(error) && elapsed < policy.maxElapsedMs;
      if (!canRetry) break;
      const delay = computeBackoffDelay(attempt, policy, random);
      if (elapsed + delay > policy.maxElapsedMs) break;
      options.onRetry?.({ attempt, delayMs: delay, error });
      await sleep(delay);
    }
  }

  throw new RetryExhaustedError(attempt, lastError);
}

/**
 * Runs `operation` with a hard timeout.
 *
 * The deadline is enforced by racing the operation against a timer, not merely
 * by aborting a signal: an operation that ignores the signal, or one that is
 * awaiting a promise which never settles, must still be bounded. The abort
 * signal is provided so cooperative callers can cancel the underlying I/O.
 */
export async function withTimeout<T>(operation: (signal: AbortSignal) => Promise<T>, timeoutMs: number, message = 'Operation timed out'): Promise<T> {
  const controller = new AbortController();
  let timer: NodeJS.Timeout | undefined;

  const deadline = new Promise<never>((_resolve, reject) => {
    timer = setTimeout(() => {
      const timeoutError = new TimeoutError(message, { timeoutMs });
      controller.abort(timeoutError);
      reject(timeoutError);
    }, timeoutMs);
  });

  try {
    return await Promise.race([operation(controller.signal), deadline]);
  } finally {
    if (timer) clearTimeout(timer);
  }
}

/** Simple bounded-concurrency helper used for parallel workflow steps. */
export async function mapWithConcurrency<T, R>(items: readonly T[], limit: number, mapper: (item: T, index: number) => Promise<R>): Promise<R[]> {
  if (limit < 1) throw new Error('Concurrency limit must be >= 1');
  const results = new Array<R>(items.length);
  let cursor = 0;

  const workers = Array.from({ length: Math.min(limit, items.length) }, async () => {
    while (true) {
      const index = cursor;
      cursor += 1;
      if (index >= items.length) return;
      const item = items[index] as T;
      results[index] = await mapper(item, index);
    }
  });

  await Promise.all(workers);
  return results;
}

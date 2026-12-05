/**
 * Deadline utility for infrastructure calls that can hang.
 *
 * A network outage has two shapes and they need different handling:
 *
 *  - **Refused** — the server is down; the driver rejects immediately, so a
 *    `try/catch` around the call is enough.
 *  - **Hung** — the server accepts the socket and never replies (a paused
 *    container, a blackholed network path, a stopped event loop). The driver
 *    neither resolves nor rejects, so `try/catch` never runs and the caller waits
 *    forever.
 *
 * ORBIT must degrade on both, so every Redis round-trip on a request path is
 * wrapped in `withDeadline`. The default is deliberately short: these are
 * auxiliary calls (rate limit, cache, lock) whose fallback is cheaper than
 * waiting.
 *
 * Note: the underlying command is *not* cancelled (this is a Promise race, not an
 * AbortSignal). For the calls wrapped here that is acceptable — they are
 * idempotent-ish auxiliary operations whose late completion is harmless, and the
 * driver's own `maxRetriesPerRequest` eventually disposes of the connection.
 */

export const DEFAULT_INFRA_TIMEOUT_MS = 250;

export class InfrastructureTimeoutError extends Error {
  public readonly timeoutMs: number;
  public readonly operation: string;

  public constructor(operation: string, timeoutMs: number) {
    super(`${operation} exceeded ${timeoutMs}ms`);
    this.name = 'InfrastructureTimeoutError';
    this.operation = operation;
    this.timeoutMs = timeoutMs;
  }
}

/** Races `operation` against a timer, rejecting with InfrastructureTimeoutError. */
export async function withDeadline<T>(operation: Promise<T>, timeoutMs = DEFAULT_INFRA_TIMEOUT_MS, label = 'infrastructure call'): Promise<T> {
  let timer: NodeJS.Timeout | undefined;
  const deadline = new Promise<never>((_resolve, reject) => {
    timer = setTimeout(() => reject(new InfrastructureTimeoutError(label, timeoutMs)), timeoutMs);
  });
  try {
    return await Promise.race([operation, deadline]);
  } finally {
    if (timer) clearTimeout(timer);
  }
}

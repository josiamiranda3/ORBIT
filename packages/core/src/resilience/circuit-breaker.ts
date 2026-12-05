/**
 * Circuit breaker with explicit CLOSED / OPEN / HALF_OPEN states.
 *
 * Design notes:
 * - A sliding failure window (not a simple counter) avoids a "resurrected"
 *   breaker staying open because of failures from an old incident.
 * - Only failures classified as retryable (transient/timeout/infrastructure)
 *   are counted. Validation or authorization failures must never open a
 *   circuit, because retrying them cannot help and would mask applications bugs.
 * - In HALF_OPEN a limited number of probe requests is admitted; other callers
 *   fail fast with `CircuitOpenError`.
 * - The breaker is intentionally *not* async inside the decision path so that
 *   the gateway can decide before allocating an upstream connection.
 */
import { CircuitOpenError } from '../errors.js';

export type CircuitState = 'CLOSED' | 'OPEN' | 'HALF_OPEN';

export interface CircuitBreakerOptions {
  /** Consecutive (or windowed) failure count that trips the breaker. */
  failureThreshold: number;
  /** Sliding window over which failures are counted. */
  failureWindowMs: number;
  /** Time in OPEN before allowing probe requests. */
  recoveryTimeoutMs: number;
  /** Successful probes required in HALF_OPEN before closing. */
  successThreshold: number;
  /** Max concurrent probes admitted while HALF_OPEN. */
  halfOpenMaxCalls: number;
  /** Optional observer, used to emit metrics and structured logs. */
  onStateChange?: (from: CircuitState, to: CircuitState, snapshot: CircuitSnapshot) => void;
  now?: () => number;
}

export interface CircuitSnapshot {
  state: CircuitState;
  failuresInWindow: number;
  consecutiveSuccesses: number;
  openedAt: number | undefined;
  lastFailureAt: number | undefined;
  rejectedCalls: number;
  totalCalls: number;
  totalFailures: number;
  totalSuccesses: number;
  inFlightProbes: number;
}

export const DEFAULT_CIRCUIT_OPTIONS: CircuitBreakerOptions = {
  failureThreshold: 5,
  failureWindowMs: 10_000,
  recoveryTimeoutMs: 10_000,
  successThreshold: 2,
  halfOpenMaxCalls: 1,
};

export class CircuitBreaker {
  public readonly name: string;
  private readonly options: CircuitBreakerOptions;
  private readonly now: () => number;

  private state: CircuitState = 'CLOSED';
  private failureTimestamps: number[] = [];
  private consecutiveSuccesses = 0;
  private openedAt: number | undefined;
  private lastFailureAt: number | undefined;
  private rejectedCalls = 0;
  private totalCalls = 0;
  private totalFailures = 0;
  private totalSuccesses = 0;
  private inFlightProbes = 0;

  public constructor(name: string, options: Partial<CircuitBreakerOptions> = {}) {
    this.name = name;
    this.options = { ...DEFAULT_CIRCUIT_OPTIONS, ...options };
    this.now = options.now ?? (() => Date.now());
    if (this.options.failureThreshold < 1) throw new Error('failureThreshold must be >= 1');
    if (this.options.successThreshold < 1) throw new Error('successThreshold must be >= 1');
  }

  public getState(): CircuitState {
    this.maybeTransitionToHalfOpen();
    return this.state;
  }

  public snapshot(): CircuitSnapshot {
    this.pruneFailures();
    return {
      state: this.getState(),
      failuresInWindow: this.failureTimestamps.length,
      consecutiveSuccesses: this.consecutiveSuccesses,
      openedAt: this.openedAt,
      lastFailureAt: this.lastFailureAt,
      rejectedCalls: this.rejectedCalls,
      totalCalls: this.totalCalls,
      totalFailures: this.totalFailures,
      totalSuccesses: this.totalSuccesses,
      inFlightProbes: this.inFlightProbes,
    };
  }

  /**
   * Throws `CircuitOpenError` when the breaker refuses the call.
   * Returns a release token that MUST be passed to `onSuccess`/`onFailure`.
   * Using try/finally is mandatory; otherwise half-open probe slots leak.
   */
  public acquire(): { probe: boolean } {
    this.totalCalls += 1;
    this.maybeTransitionToHalfOpen();

    if (this.state === 'OPEN') {
      this.rejectedCalls += 1;
      throw new CircuitOpenError(this.name, this.secondsUntilRecovery());
    }

    if (this.state === 'HALF_OPEN') {
      if (this.inFlightProbes >= this.options.halfOpenMaxCalls) {
        this.rejectedCalls += 1;
        throw new CircuitOpenError(this.name, this.secondsUntilRecovery());
      }
      this.inFlightProbes += 1;
      return { probe: true };
    }

    return { probe: false };
  }

  public onSuccess(token: { probe: boolean }): void {
    this.totalSuccesses += 1;
    if (token.probe) this.inFlightProbes = Math.max(0, this.inFlightProbes - 1);

    if (this.state === 'HALF_OPEN') {
      this.consecutiveSuccesses += 1;
      if (this.consecutiveSuccesses >= this.options.successThreshold) {
        this.transitionTo('CLOSED');
      }
      return;
    }

    // A success in CLOSED state resets the failure window: a service that
    // answers again should not trip on aggregate noise.
    this.failureTimestamps = [];
  }

  public onFailure(token: { probe: boolean }, retryable = true): void {
    if (token.probe) this.inFlightProbes = Math.max(0, this.inFlightProbes - 1);

    if (!retryable) {
      // Non-retryable failures are business answers (4xx), not outages.
      return;
    }

    this.totalFailures += 1;
    this.lastFailureAt = this.now();
    this.failureTimestamps.push(this.lastFailureAt);
    this.pruneFailures();

    if (this.state === 'HALF_OPEN') {
      this.transitionTo('OPEN');
      return;
    }

    if (this.failureTimestamps.length >= this.options.failureThreshold) {
      this.transitionTo('OPEN');
    }
  }

  /** Administrative reset, used by tests and by operator tooling. */
  public reset(): void {
    this.failureTimestamps = [];
    this.consecutiveSuccesses = 0;
    this.inFlightProbes = 0;
    this.transitionTo('CLOSED');
  }

  /** Executes `fn` under breaker protection. */
  public async execute<T>(fn: () => Promise<T>, isRetryable: (error: unknown) => boolean = defaultRetryable): Promise<T> {
    const token = this.acquire();
    try {
      const result = await fn();
      this.onSuccess(token);
      return result;
    } catch (error) {
      this.onFailure(token, isRetryable(error));
      throw error;
    }
  }

  private secondsUntilRecovery(): number {
    if (this.openedAt === undefined) return 1;
    const remaining = this.options.recoveryTimeoutMs - (this.now() - this.openedAt);
    return Math.max(0.2, remaining / 1000);
  }

  private maybeTransitionToHalfOpen(): void {
    if (this.state !== 'OPEN' || this.openedAt === undefined) return;
    if (this.now() - this.openedAt >= this.options.recoveryTimeoutMs) {
      this.transitionTo('HALF_OPEN');
    }
  }

  private pruneFailures(): void {
    const cutoff = this.now() - this.options.failureWindowMs;
    this.failureTimestamps = this.failureTimestamps.filter((timestamp) => timestamp >= cutoff);
  }

  private transitionTo(next: CircuitState): void {
    const previous = this.state;
    if (previous === next) return;
    this.state = next;
    this.consecutiveSuccesses = 0;
    this.inFlightProbes = 0;

    if (next === 'OPEN') {
      this.openedAt = this.now();
    } else if (next === 'CLOSED') {
      this.failureTimestamps = [];
      this.openedAt = undefined;
    }

    this.options.onStateChange?.(previous, next, this.snapshot());
  }
}

function defaultRetryable(error: unknown): boolean {
  const candidate = error as { retryable?: boolean };
  if (typeof candidate?.retryable === 'boolean') return candidate.retryable;
  return true;
}

/**
 * Registry of named breakers so that the gateway and orchestrator share one
 * instance per upstream service (per-service configuration requirement).
 */
export class CircuitBreakerRegistry {
  private readonly breakers = new Map<string, CircuitBreaker>();
  private readonly defaults: Partial<CircuitBreakerOptions>;
  private readonly overrides: Map<string, Partial<CircuitBreakerOptions>>;

  public constructor(defaults: Partial<CircuitBreakerOptions> = {}, overrides: Record<string, Partial<CircuitBreakerOptions>> = {}) {
    this.defaults = defaults;
    this.overrides = new Map(Object.entries(overrides));
  }

  public get(target: string): CircuitBreaker {
    const existing = this.breakers.get(target);
    if (existing) return existing;
    const breaker = new CircuitBreaker(target, { ...this.defaults, ...(this.overrides.get(target) ?? {}) });
    this.breakers.set(target, breaker);
    return breaker;
  }

  public snapshots(): Record<string, CircuitSnapshot> {
    const result: Record<string, CircuitSnapshot> = {};
    for (const [name, breaker] of this.breakers) result[name] = breaker.snapshot();
    return result;
  }

  public resetAll(): void {
    for (const breaker of this.breakers.values()) breaker.reset();
  }
}

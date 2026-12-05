/**
 * Distributed lock implemented with Redis (SET NX PX) plus a fencing token.
 *
 * Guarantees and limits (documented in docs/FAULT_TOLERANCE.md):
 * - Acquisition is atomic (`SET key token NX PX ttl`).
 * - Release is compare-and-delete via Lua, so a lock whose TTL expired and was
 *   re-acquired by another owner is never released by the stale owner.
 * - Extension is compare-and-pexpire, again ownership-checked.
 * - A monotonically increasing fencing token is stored next to the lock; a
 *   resource that checks the token can reject writes from a stale owner.
 * - Redis locks are NOT a replacement for PostgreSQL transactional guarantees.
 *   They are used only for coarse cross-instance coordination where a race is
 *   possible but a DB constraint is not the natural guard.
 */
import { randomUUID } from 'node:crypto';
import { withDeadline } from './deadline.js';

export interface LockHandle {
  key: string;
  token: string;
  fencingToken: number;
  expiresAt: number;
}

export interface AcquireOptions {
  ttlMs?: number;
  waitTimeoutMs?: number;
  retryDelayMs?: number;
}

export interface LockBackend {
  set(key: string, value: string, mode: 'PX', ttlMs: number, flag: 'NX'): Promise<'OK' | null>;
  pexpire(key: string, ttlMs: number): Promise<number>;
  get(key: string): Promise<string | null>;
  del(key: string): Promise<number>;
  incr(key: string): Promise<number>;
  eval(script: string, numKeys: number, ...args: Array<string | number>): Promise<unknown>;
}

const RELEASE_SCRIPT = `
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
else
  return 0
end
`;

const EXTEND_SCRIPT = `
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('PEXPIRE', KEYS[1], ARGV[2])
else
  return 0
end
`;

export class DistributedLock {
  private readonly backend: LockBackend;
  private readonly prefix: string;
  private readonly fencingPrefix: string;
  private readonly now: () => number;
  private readonly sleep: (ms: number) => Promise<void>;

  public constructor(backend: LockBackend, options: { prefix?: string; now?: () => number; sleep?: (ms: number) => Promise<void> } = {}) {
    this.backend = backend;
    this.prefix = options.prefix ?? 'orbit:lock';
    this.fencingPrefix = `${this.prefix}:fence`;
    this.now = options.now ?? (() => Date.now());
    this.sleep = options.sleep ?? ((ms) => new Promise((resolve) => setTimeout(resolve, ms)));
  }

  /** Acquires the lock, waiting up to `waitTimeoutMs`. Returns null on timeout. */
  public async acquire(resource: string, options: AcquireOptions = {}): Promise<LockHandle | null> {
    const ttlMs = options.ttlMs ?? 10_000;
    const waitTimeoutMs = options.waitTimeoutMs ?? 0;
    const retryDelayMs = options.retryDelayMs ?? 50;
    const deadline = this.now() + waitTimeoutMs;

    while (true) {
      const token = randomUUID();
      const key = `${this.prefix}:${resource}`;
      // Bounded: a hung Redis must surface as a failed acquisition (the caller
      // then skips this target) rather than stalling the health sweep.
      const result = await withDeadline(this.backend.set(key, token, 'PX', ttlMs, 'NX'), 250, 'redis lock acquire');
      if (result === 'OK') {
        const fencingToken = await this.backend.incr(`${this.fencingPrefix}:${resource}`);
        return { key, token, fencingToken, expiresAt: this.now() + ttlMs };
      }
      if (this.now() >= deadline) return null;
      const remaining = deadline - this.now();
      await this.sleep(Math.min(retryDelayMs, Math.max(1, remaining)));
    }
  }

  /** Extends a held lock. Returns false when ownership was lost. */
  public async extend(handle: LockHandle, ttlMs: number): Promise<boolean> {
    const result = await withDeadline(this.backend.eval(EXTEND_SCRIPT, 1, handle.key, handle.token, String(ttlMs)), 250, 'redis lock extend');
    if (Number(result) === 1) {
      handle.expiresAt = this.now() + ttlMs;
      return true;
    }
    return false;
  }

  /** Releases only if still owned. Safe against expired-then-reacquired locks. */
  public async release(handle: LockHandle): Promise<boolean> {
    const result = await withDeadline(this.backend.eval(RELEASE_SCRIPT, 1, handle.key, handle.token), 250, 'redis lock release');
    return Number(result) === 1;
  }

  /** Runs `fn` under the lock; throws when the lock cannot be acquired. */
  public async withLock<T>(resource: string, fn: () => Promise<T>, options: AcquireOptions = {}): Promise<T> {
    const handle = await this.acquire(resource, options);
    if (!handle) throw new LockNotAcquiredError(resource);
    try {
      return await fn();
    } finally {
      await this.release(handle).catch(() => undefined);
    }
  }
}

export class LockNotAcquiredError extends Error {
  public readonly resource: string;

  public constructor(resource: string) {
    super(`Could not acquire distributed lock for "${resource}"`);
    this.name = 'LockNotAcquiredError';
    this.resource = resource;
  }
}

/**
 * In-process lock backend used by unit tests and as a Redis-less fallback.
 * It implements the same semantics, including expiry.
 */
export class InMemoryLockBackend implements LockBackend {
  private readonly store = new Map<string, { value: string; expiresAt: number | null }>();
  private readonly counters = new Map<string, number>();
  private readonly now: () => number;

  public constructor(options: { now?: () => number } = {}) {
    this.now = options.now ?? (() => Date.now());
  }

  public async set(key: string, value: string, mode: 'PX', ttlMs: number, flag: 'NX'): Promise<'OK' | null> {
    // Parameters mirror the Redis SET signature so the in-memory backend is a
    // drop-in replacement; only NX + PX is supported by design.
    void mode;
    void flag;
    const existing = this.store.get(key);
    if (existing && (existing.expiresAt === null || existing.expiresAt > this.now())) return null;
    this.store.set(key, { value, expiresAt: this.now() + ttlMs });
    return 'OK';
  }

  public async pexpire(key: string, ttlMs: number): Promise<number> {
    const entry = this.store.get(key);
    if (!entry) return 0;
    entry.expiresAt = this.now() + ttlMs;
    return 1;
  }

  public async get(key: string): Promise<string | null> {
    const entry = this.store.get(key);
    if (!entry) return null;
    if (entry.expiresAt !== null && entry.expiresAt <= this.now()) {
      this.store.delete(key);
      return null;
    }
    return entry.value;
  }

  public async del(key: string): Promise<number> {
    return this.store.delete(key) ? 1 : 0;
  }

  public async incr(key: string): Promise<number> {
    const next = (this.counters.get(key) ?? 0) + 1;
    this.counters.set(key, next);
    return next;
  }

  public async eval(script: string, _numKeys: number, ...args: Array<string | number>): Promise<unknown> {
    const [key, expected] = args as [string, string];
    const current = await this.get(key);
    if (current !== expected) return 0;
    if (script.includes('PEXPIRE')) {
      const ttl = Number(args[2]);
      return this.pexpire(key, ttl);
    }
    return this.del(key);
  }
}

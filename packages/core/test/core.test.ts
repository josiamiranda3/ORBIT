import { describe, expect, it } from 'vitest';
import {
  CircuitBreaker,
  CircuitBreakerRegistry,
  CircuitOpenError,
  InMemoryRateLimiter,
  RedisRateLimiter,
  withDeadline,
  assertProductionSecrets,
  loadConfig,
  baseEnvSchema,
  ConfigurationError,
  InfrastructureTimeoutError,
  computeBackoffDelay,
  retry,
  RetryExhaustedError,
  withTimeout,
  mapWithConcurrency,
  DistributedLock,
  InMemoryLockBackend,
  LoadBalancer,
  ServiceAuthenticator,
  ValidationError,
  UpstreamError,
  TimeoutError,
  parsePagination,
  buildPaginationMeta,
  toAppError,
  isRetryableClass,
  hashApiKey,
  parseApiKey,
  generateApiKey,
  verifyApiKey,
  hashPassword,
  verifyPassword,
  generateRefreshToken,
  hashRefreshToken,
  issueAccessToken,
  verifyAccessToken,
  hasPermission,
  rolePermissions,
  parseTraceparent,
  buildContext,
  runWithContext,
  getContext,
} from '../src/index.js';

// ---------------------------------------------------------------------------
// Circuit breaker
// ---------------------------------------------------------------------------
describe('CircuitBreaker', () => {
  it('stays CLOSED while calls succeed', async () => {
    const breaker = new CircuitBreaker('svc', { failureThreshold: 3 });
    for (let index = 0; index < 10; index += 1) {
      await breaker.execute(async () => 'ok');
    }
    expect(breaker.getState()).toBe('CLOSED');
    expect(breaker.snapshot().totalSuccesses).toBe(10);
  });

  it('opens after the configured number of failures inside the window', async () => {
    let now = 1_000;
    const breaker = new CircuitBreaker('svc', { failureThreshold: 3, failureWindowMs: 5_000, now: () => now });
    for (let index = 0; index < 3; index += 1) {
      await expect(breaker.execute(async () => { throw new UpstreamError('boom'); })).rejects.toThrow();
      now += 100;
    }
    expect(breaker.getState()).toBe('OPEN');
    expect(breaker.snapshot().totalFailures).toBe(3);
  });

  it('rejects calls immediately while OPEN', async () => {
    const breaker = new CircuitBreaker('svc', { failureThreshold: 1 });
    await expect(breaker.execute(async () => { throw new UpstreamError('boom'); })).rejects.toThrow();
    expect(breaker.getState()).toBe('OPEN');
    await expect(breaker.execute(async () => 'never')).rejects.toBeInstanceOf(CircuitOpenError);
    expect(breaker.snapshot().rejectedCalls).toBe(1);
  });

  it('does not count non-retryable failures', async () => {
    const breaker = new CircuitBreaker('svc', { failureThreshold: 2 });
    for (let index = 0; index < 5; index += 1) {
      await expect(breaker.execute(async () => { throw new ValidationError('bad'); })).rejects.toThrow();
    }
    expect(breaker.getState()).toBe('CLOSED');
    expect(breaker.snapshot().totalFailures).toBe(0);
  });

  it('transitions OPEN -> HALF_OPEN -> CLOSED after successful probes', async () => {
    let now = 0;
    const states: string[] = [];
    const breaker = new CircuitBreaker('svc', {
      failureThreshold: 1,
      recoveryTimeoutMs: 1_000,
      successThreshold: 2,
      halfOpenMaxCalls: 1,
      now: () => now,
      onStateChange: (_from, to) => states.push(to),
    });

    await expect(breaker.execute(async () => { throw new UpstreamError('down'); })).rejects.toThrow();
    expect(breaker.getState()).toBe('OPEN');

    now = 1_500;
    expect(breaker.getState()).toBe('HALF_OPEN');

    await breaker.execute(async () => 'ok');
    expect(breaker.getState()).toBe('HALF_OPEN');
    await breaker.execute(async () => 'ok');
    expect(breaker.getState()).toBe('CLOSED');
    expect(states).toEqual(['OPEN', 'HALF_OPEN', 'CLOSED']);
  });

  it('limits concurrent probes while HALF_OPEN', async () => {
    let now = 0;
    const breaker = new CircuitBreaker('svc', { failureThreshold: 1, recoveryTimeoutMs: 100, halfOpenMaxCalls: 1, now: () => now });
    await expect(breaker.execute(async () => { throw new UpstreamError('down'); })).rejects.toThrow();
    now = 200;

    let release: () => void = () => undefined;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const first = breaker.execute(async () => {
      await gate;
      return 'ok';
    });
    await expect(breaker.execute(async () => 'ok')).rejects.toBeInstanceOf(CircuitOpenError);
    release();
    await first;
  });

  it('re-opens when a HALF_OPEN probe fails', async () => {
    let now = 0;
    const breaker = new CircuitBreaker('svc', { failureThreshold: 1, recoveryTimeoutMs: 100, now: () => now });
    await expect(breaker.execute(async () => { throw new UpstreamError('down'); })).rejects.toThrow();
    now = 200;
    await expect(breaker.execute(async () => { throw new UpstreamError('still down'); })).rejects.toThrow();
    expect(breaker.getState()).toBe('OPEN');
  });

  it('forgets old failures outside the window', async () => {
    let now = 0;
    const breaker = new CircuitBreaker('svc', { failureThreshold: 2, failureWindowMs: 1_000, now: () => now });
    await expect(breaker.execute(async () => { throw new UpstreamError('a'); })).rejects.toThrow();
    now = 5_000;
    await expect(breaker.execute(async () => { throw new UpstreamError('b'); })).rejects.toThrow();
    expect(breaker.getState()).toBe('CLOSED');
  });

  it('exposes per-target configuration through the registry', () => {
    const registry = new CircuitBreakerRegistry({ failureThreshold: 5 }, { special: { failureThreshold: 1 } });
    expect(registry.get('special').snapshot().failuresInWindow).toBe(0);
    registry.get('special').acquire();
    expect(Object.keys(registry.snapshots())).toContain('special');
    registry.resetAll();
  });
});

// ---------------------------------------------------------------------------
// Retry / timeout
// ---------------------------------------------------------------------------
describe('retry engine', () => {
  it('succeeds on the first attempt without sleeping', async () => {
    let calls = 0;
    const result = await retry(async () => {
      calls += 1;
      return 'value';
    }, { maxAttempts: 3 });
    expect(result).toBe('value');
    expect(calls).toBe(1);
  });

  it('retries retryable failures and eventually succeeds', async () => {
    let attempts = 0;
    const result = await retry(async () => {
      attempts += 1;
      if (attempts < 3) throw new UpstreamError('transient');
      return attempts;
    }, { maxAttempts: 5, sleep: async () => undefined });
    expect(result).toBe(3);
  });

  it('does not retry a non-retryable error', async () => {
    let attempts = 0;
    await expect(
      retry(async () => {
        attempts += 1;
        throw new ValidationError('permanent');
      }, { maxAttempts: 5, sleep: async () => undefined }),
    ).rejects.toBeInstanceOf(RetryExhaustedError);
    expect(attempts).toBe(1);
  });

  it('exhausts attempts and surfaces the last error', async () => {
    const promise = retry(async () => { throw new UpstreamError('always'); }, { maxAttempts: 3, sleep: async () => undefined });
    await expect(promise).rejects.toBeInstanceOf(RetryExhaustedError);
    await promise.catch((error: RetryExhaustedError) => {
      expect(error.attempts).toBe(3);
    });
  });

  it('computes exponential backoff with jitter bounds', () => {
    const policy = { initialDelayMs: 100, maxDelayMs: 1_000, backoffMultiplier: 2, jitter: false };
    expect(computeBackoffDelay(1, policy)).toBe(100);
    expect(computeBackoffDelay(2, policy)).toBe(200);
    expect(computeBackoffDelay(3, policy)).toBe(400);
    expect(computeBackoffDelay(10, policy)).toBe(1_000);

    const jittered = computeBackoffDelay(3, { ...policy, jitter: true }, () => 0.5);
    expect(jittered).toBeGreaterThanOrEqual(200);
    expect(jittered).toBeLessThanOrEqual(400);
  });

  it('aborts an operation that exceeds its timeout', async () => {
    await expect(
      withTimeout(async (signal) => {
        await new Promise((resolve) => setTimeout(resolve, 500));
        return signal.aborted ? 'aborted' : 'completed';
      }, 50),
    ).rejects.toBeInstanceOf(TimeoutError);
  });

  it('runs a mapper with bounded concurrency', async () => {
    let active = 0;
    let peak = 0;
    const results = await mapWithConcurrency([1, 2, 3, 4, 5, 6], 2, async (item) => {
      active += 1;
      peak = Math.max(peak, active);
      await new Promise((resolve) => setTimeout(resolve, 10));
      active -= 1;
      return item * 2;
    });
    expect(results).toEqual([2, 4, 6, 8, 10, 12]);
    expect(peak).toBeLessThanOrEqual(2);
  });
});

// ---------------------------------------------------------------------------
// Rate limiting
// ---------------------------------------------------------------------------
describe('rate limiting', () => {
  it('allows a burst up to capacity then denies', () => {
    let now = 0;
    const limiter = new InMemoryRateLimiter({ ratePerSecond: 10, burst: 5 }, { now: () => now });
    const decisions = Array.from({ length: 7 }, () => limiter.consume('key'));
    expect(decisions.filter((decision) => decision.allowed)).toHaveLength(5);
    expect(decisions.filter((decision) => !decision.allowed)).toHaveLength(2);
    expect(decisions[6]?.retryAfterMs).toBeGreaterThan(0);
    now += 500;
    expect(limiter.consume('key').allowed).toBe(true);
  });

  it('refills tokens over time', () => {
    let now = 0;
    const limiter = new InMemoryRateLimiter({ ratePerSecond: 4, burst: 4 }, { now: () => now });
    for (let index = 0; index < 4; index += 1) limiter.consume('key');
    expect(limiter.consume('key').allowed).toBe(false);
    now = 1_000;
    expect(limiter.consume('key').allowed).toBe(true);
  });

  it('isolates buckets per key', () => {
    const limiter = new InMemoryRateLimiter({ ratePerSecond: 1, burst: 2 });
    expect(limiter.consume('a').allowed).toBe(true);
    expect(limiter.consume('a').allowed).toBe(true);
    expect(limiter.consume('a').allowed).toBe(false);
    expect(limiter.consume('b').allowed).toBe(true);
  });

  it('falls back to a local bucket when Redis is unavailable', async () => {
    const brokenRedis = {
      eval: async () => {
        throw new Error('redis down');
      },
    };
    const limiter = new RedisRateLimiter(brokenRedis, { ratePerSecond: 1, burst: 2 });
    expect((await limiter.consume('key')).allowed).toBe(true);
    expect(limiter.isDegraded()).toBe(true);
    await limiter.consume('key');
    expect((await limiter.consume('key')).allowed).toBe(false);
  });

  it('uses the Lua-backed decision when Redis answers', async () => {
    const redis = {
      eval: async () => [1, 9, 0, Date.now() + 1_000],
    };
    const limiter = new RedisRateLimiter(redis, { ratePerSecond: 10, burst: 10 });
    const decision = await limiter.consume('key');
    expect(decision.allowed).toBe(true);
    expect(decision.remaining).toBe(9);
    expect(limiter.isDegraded()).toBe(false);
  });
});

// ---------------------------------------------------------------------------
// Distributed lock
// ---------------------------------------------------------------------------
describe('distributed lock', () => {
  it('grants the lock to exactly one contender', async () => {
    const backend = new InMemoryLockBackend();
    const lock = new DistributedLock(backend);
    const first = await lock.acquire('resource');
    const second = await lock.acquire('resource');
    expect(first).not.toBeNull();
    expect(second).toBeNull();
    await lock.release(first!);
    const third = await lock.acquire('resource');
    expect(third).not.toBeNull();
  });

  it('refuses to release a lock owned by another token', async () => {
    const backend = new InMemoryLockBackend();
    const lock = new DistributedLock(backend);
    const handle = await lock.acquire('resource', { ttlMs: 10 });
    expect(handle).not.toBeNull();
    const forged = { ...handle!, token: 'other' };
    expect(await lock.release(forged)).toBe(false);
    expect(await lock.release(handle!)).toBe(true);
  });

  it('issues monotonically increasing fencing tokens', async () => {
    const backend = new InMemoryLockBackend();
    const lock = new DistributedLock(backend);
    const first = await lock.acquire('resource');
    await lock.release(first!);
    const second = await lock.acquire('resource');
    expect(second!.fencingToken).toBeGreaterThan(first!.fencingToken);
  });

  it('respects TTL expiry', async () => {
    let now = 0;
    const backend = new InMemoryLockBackend({ now: () => now });
    const lock = new DistributedLock(backend, { now: () => now });
    const handle = await lock.acquire('resource', { ttlMs: 100 });
    expect(handle).not.toBeNull();
    now = 200;
    const reopened = await lock.acquire('resource', { ttlMs: 100 });
    expect(reopened).not.toBeNull();
    expect(await lock.release(handle!)).toBe(false);
  });

  it('bounds the wait when the lock is held', async () => {
    const backend = new InMemoryLockBackend();
    const lock = new DistributedLock(backend, { sleep: async () => undefined });
    const holder = await lock.acquire('resource');
    const contender = await lock.acquire('resource', { waitTimeoutMs: 50 });
    expect(contender).toBeNull();
    await lock.release(holder!);
  });

  it('runs a critical section under withLock', async () => {
    const backend = new InMemoryLockBackend();
    const lock = new DistributedLock(backend);
    const result = await lock.withLock('resource', async () => 'critical');
    expect(result).toBe('critical');
  });
});

// ---------------------------------------------------------------------------
// Production secret guard
// ---------------------------------------------------------------------------
describe('assertProductionSecrets', () => {
  const base = { SERVICE_NAME: 'api-gateway', NODE_ENV: 'production' };
  const devJwt = 'change-me-dev-only-jwt-secret-0000000000000000000000000000';
  const realJwt = 'a-real-production-secret-000000000000000000000000';

  it('refuses a committed development secret in production', () => {
    expect(() => assertProductionSecrets({ ...base, JWT_SECRET: devJwt, SERVICE_AUTH_SECRET: realJwt })).toThrow(ConfigurationError);
  });

  it('names the offending key so the operator can fix it', () => {
    expect(() => assertProductionSecrets({ ...base, JWT_SECRET: devJwt, SERVICE_AUTH_SECRET: realJwt })).toThrow(/JWT_SECRET/);
  });

  it('accepts real secrets in production', () => {
    expect(() => assertProductionSecrets({ ...base, JWT_SECRET: realJwt, SERVICE_AUTH_SECRET: realJwt })).not.toThrow();
  });

  it('allows the development secret outside production', () => {
    expect(() =>
      assertProductionSecrets({ SERVICE_NAME: 'api-gateway', NODE_ENV: 'development', JWT_SECRET: devJwt, SERVICE_AUTH_SECRET: devJwt }),
    ).not.toThrow();
  });

  it('is wired into loadConfig, not just callable', () => {
    expect(() => loadConfig(baseEnvSchema, { ...base, JWT_SECRET: devJwt, SERVICE_AUTH_SECRET: realJwt })).toThrow(ConfigurationError);
  });
});

// ---------------------------------------------------------------------------
// Deadline (hung infrastructure)
// ---------------------------------------------------------------------------
describe('withDeadline', () => {
  it('returns the value when the operation settles in time', async () => {
    await expect(withDeadline(Promise.resolve('ok'), 1_000, 'test')).resolves.toBe('ok');
  });

  it('converts a hang into an InfrastructureTimeoutError', async () => {
    // Regression: a *paused* Redis accepts the socket and never replies. Without
    // a deadline the caller awaited forever and the request never reached the
    // local rate-limit fallback, so the gateway stalled instead of degrading.
    const neverSettles = new Promise<string>(() => undefined);
    await expect(withDeadline(neverSettles, 30, 'redis eval')).rejects.toBeInstanceOf(InfrastructureTimeoutError);
  });

  it('propagates a rejection from the underlying operation', async () => {
    await expect(withDeadline(Promise.reject(new Error('boom')), 1_000, 'test')).rejects.toThrow('boom');
  });

  it('lets the rate limiter fall back instead of hanging', async () => {
    const hungRedis = {
      eval: () => new Promise<unknown>(() => undefined),
    };
    const limiter = new RedisRateLimiter(hungRedis, { ratePerSecond: 1, burst: 2 }, { commandTimeoutMs: 30 });
    const startedAt = Date.now();
    const decision = await limiter.consume('key');
    expect(decision.allowed).toBe(true);
    expect(limiter.isDegraded()).toBe(true);
    expect(Date.now() - startedAt).toBeLessThan(2_000);
  });
});

// ---------------------------------------------------------------------------
// Load balancing
// ---------------------------------------------------------------------------
describe('load balancing', () => {
  const instances = [
    { id: 'a', weight: 1 },
    { id: 'b', weight: 1 },
    { id: 'c', weight: 1 },
  ];

  it('distributes round robin evenly', () => {
    const balancer = new LoadBalancer();
    const picks = Array.from({ length: 9 }, () => balancer.pick('ROUND_ROBIN', instances)?.id);
    expect(picks.filter((id) => id === 'a')).toHaveLength(3);
    expect(picks.filter((id) => id === 'b')).toHaveLength(3);
    expect(picks.filter((id) => id === 'c')).toHaveLength(3);
  });

  it('honours weights in smooth weighted round robin', () => {
    const balancer = new LoadBalancer();
    const weighted = [
      { id: 'heavy', weight: 3 },
      { id: 'light', weight: 1 },
    ];
    const picks = balancer.pickWeightedSequence(weighted, 8).map((item) => item.id);
    expect(picks.filter((id) => id === 'heavy')).toHaveLength(6);
    expect(picks.filter((id) => id === 'light')).toHaveLength(2);
    // Smooth: the heavy instance must not be emitted 3 times in a row.
    expect(picks.slice(0, 3)).not.toEqual(['heavy', 'heavy', 'heavy']);
  });

  it('picks the instance with the fewest in-flight requests', () => {
    const balancer = new LoadBalancer();
    const loads: Record<string, number> = { a: 5, b: 1, c: 3 };
    const picked = balancer.pick('LEAST_CONNECTIONS', instances, (candidate) => loads[candidate.id] ?? 0);
    expect(picked?.id).toBe('b');
  });

  it('returns undefined for an empty candidate set', () => {
    expect(new LoadBalancer().pick('ROUND_ROBIN', [])).toBeUndefined();
  });
});

// ---------------------------------------------------------------------------
// Service auth
// ---------------------------------------------------------------------------
describe('service authentication', () => {
  const authenticator = new ServiceAuthenticator({ secret: 'a'.repeat(40) });

  it('signs and verifies a request', () => {
    const header = authenticator.signRequest('inventory-service', { method: 'POST', path: '/reservations', body: '{"a":1}' });
    const identity = authenticator.verifyRequest(header, { method: 'POST', path: '/reservations', body: '{"a":1}' });
    expect(identity.serviceId).toBe('inventory-service');
  });

  it('rejects a tampered body', () => {
    const header = authenticator.signRequest('svc', { method: 'POST', path: '/x', body: '{"a":1}' });
    expect(() => authenticator.verifyRequest(header, { method: 'POST', path: '/x', body: '{"a":2}' })).toThrow();
  });

  it('rejects a tampered path', () => {
    const header = authenticator.signRequest('svc', { method: 'POST', path: '/allowed' });
    expect(() => authenticator.verifyRequest(header, { method: 'POST', path: '/admin' })).toThrow();
  });

  it('rejects an expired timestamp', () => {
    const header = authenticator.signRequest('svc', { method: 'GET', path: '/x' });
    expect(() => authenticator.verifyRequest(header, { method: 'GET', path: '/x' }, Date.now() + 120_000)).toThrow(/skew/);
  });

  it('detects replay of the same header', () => {
    const header = authenticator.signRequest('svc-replay', { method: 'GET', path: '/x' });
    authenticator.verifyRequest(header, { method: 'GET', path: '/x' });
    expect(() => authenticator.verifyRequest(header, { method: 'GET', path: '/x' })).toThrow(/Replayed/);
  });

  it('rejects a malformed header', () => {
    expect(() => authenticator.verifyRequest('garbage', { method: 'GET', path: '/x' })).toThrow();
    expect(() => authenticator.verifyRequest(undefined, { method: 'GET', path: '/x' })).toThrow();
  });

  it('rejects a wrong secret', () => {
    const other = new ServiceAuthenticator({ secret: 'b'.repeat(40) });
    const header = other.signRequest('svc', { method: 'GET', path: '/x' });
    expect(() => authenticator.verifyRequest(header, { method: 'GET', path: '/x' })).toThrow();
  });
});

// ---------------------------------------------------------------------------
// Password / API key / JWT
// ---------------------------------------------------------------------------
describe('credential handling', () => {
  it('hashes and verifies a password', async () => {
    const hash = await hashPassword('S3cure-Password!');
    expect(hash.startsWith('scrypt$')).toBe(true);
    expect(await verifyPassword('S3cure-Password!', hash)).toBe(true);
    expect(await verifyPassword('wrong-password', hash)).toBe(false);
  });

  it('rejects short passwords', async () => {
    await expect(hashPassword('short')).rejects.toThrow();
  });

  it('refuses malformed hashes', async () => {
    expect(await verifyPassword('x', 'not-a-hash')).toBe(false);
  });

  it('generates verifiable API keys', () => {
    const generated = generateApiKey();
    const parsed = parseApiKey(generated.plaintext);
    expect(parsed).not.toBeNull();
    expect(parsed!.prefix).toBe(generated.prefix);
    expect(verifyApiKey(generated.plaintext, generated.hash)).toBe(true);
    expect(verifyApiKey(generated.plaintext.replace(/.$/, 'x'), generated.hash)).toBe(false);
    expect(hashApiKey(parsed!.secret)).toBe(generated.hash);
  });

  it('rejects malformed API keys', () => {
    expect(parseApiKey('not-an-orbit-key')).toBeNull();
    expect(verifyApiKey('not-an-orbit-key', 'abc')).toBe(false);
  });

  it('generates distinct refresh tokens with stable hashes', () => {
    const first = generateRefreshToken();
    const second = generateRefreshToken();
    expect(first.token).not.toBe(second.token);
    expect(hashRefreshToken(first.token)).toBe(first.hash);
  });

  it('issues and verifies access tokens', () => {
    const config = {
      secret: 'j'.repeat(40),
      issuer: 'orbit',
      audience: 'orbit-api',
      accessTtlSeconds: 60,
      refreshTtlSeconds: 3_600,
    };
    const issued = issueAccessToken(config, { subject: 'user-1', role: 'OPERATOR', type: 'user', tokenVersion: 3 });
    const claims = verifyAccessToken(config, issued.token);
    expect(claims.sub).toBe('user-1');
    expect(claims.role).toBe('OPERATOR');
    expect(claims.ver).toBe(3);
  });

  it('rejects a token signed with another secret', () => {
    const config = { secret: 'k'.repeat(40), issuer: 'orbit', audience: 'orbit-api', accessTtlSeconds: 60, refreshTtlSeconds: 3_600 };
    const issued = issueAccessToken(config, { subject: 'user-1', role: 'VIEWER', type: 'user' });
    expect(() => verifyAccessToken({ ...config, secret: 'z'.repeat(40) }, issued.token)).toThrow(/Invalid/);
  });

  it('rejects an expired token', () => {
    const config = { secret: 'l'.repeat(40), issuer: 'orbit', audience: 'orbit-api', accessTtlSeconds: -10, refreshTtlSeconds: 3_600 };
    const issued = issueAccessToken(config, { subject: 'user-1', role: 'VIEWER', type: 'user' });
    expect(() => verifyAccessToken(config, issued.token)).toThrow(/expired/i);
  });
});

// ---------------------------------------------------------------------------
// RBAC
// ---------------------------------------------------------------------------
describe('RBAC', () => {
  it('grants ADMIN every permission', () => {
    expect(hasPermission('ADMIN', 'admin:all')).toBe(true);
    expect(hasPermission('ADMIN', 'workflows:execute')).toBe(true);
  });

  it('restricts VIEWER to read permissions', () => {
    expect(hasPermission('VIEWER', 'workflows:read')).toBe(true);
    expect(hasPermission('VIEWER', 'workflows:execute')).toBe(false);
    expect(hasPermission('VIEWER', 'admin:all')).toBe(false);
  });

  it('lets OPERATOR execute but not administer', () => {
    expect(hasPermission('OPERATOR', 'workflows:execute')).toBe(true);
    expect(hasPermission('OPERATOR', 'sagas:compensate')).toBe(true);
    expect(hasPermission('OPERATOR', 'admin:all')).toBe(false);
  });

  it('honours explicit scopes', () => {
    expect(hasPermission('VIEWER', 'workflows:execute', ['workflows:execute'])).toBe(true);
    expect(hasPermission('VIEWER', 'workflows:execute', ['*'])).toBe(true);
  });

  it('exposes role permission sets', () => {
    expect(rolePermissions('SERVICE').has('discovery:read')).toBe(true);
  });
});

// ---------------------------------------------------------------------------
// HTTP helpers
// ---------------------------------------------------------------------------
describe('http helpers', () => {
  it('parses pagination with defaults and bounds', () => {
    expect(parsePagination({})).toEqual({ page: 1, pageSize: 20, offset: 0 });
    expect(parsePagination({ page: '3', pageSize: '10' })).toEqual({ page: 3, pageSize: 10, offset: 20 });
    expect(parsePagination({ pageSize: '1000' }).pageSize).toBe(100);
  });

  it('rejects invalid pagination', () => {
    expect(() => parsePagination({ page: '0' })).toThrow(ValidationError);
    expect(() => parsePagination({ pageSize: '-1' })).toThrow(ValidationError);
  });

  it('builds pagination metadata', () => {
    expect(buildPaginationMeta(2, 10, 35)).toEqual({
      page: 2,
      pageSize: 10,
      total: 35,
      totalPages: 4,
      hasNext: true,
      hasPrevious: true,
    });
  });

  it('classifies failures', () => {
    expect(isRetryableClass('TIMEOUT')).toBe(true);
    expect(isRetryableClass('INFRASTRUCTURE')).toBe(true);
    expect(isRetryableClass('VALIDATION')).toBe(false);
    expect(isRetryableClass('PERMANENT')).toBe(false);
  });

  it('maps unknown errors to InternalError without leaking internals', () => {
    const mapped = toAppError(new Error('secret database password'));
    expect(mapped.status).toBe(500);
    expect(mapped.code).toBe('INTERNAL_ERROR');
  });

  it('maps a connection refusal to an upstream error', () => {
    const error = Object.assign(new Error('connect ECONNREFUSED'), { code: 'ECONNREFUSED' });
    expect(toAppError(error).status).toBe(502);
  });

  it('parses a W3C traceparent', () => {
    expect(parseTraceparent('00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01')).toBe('4bf92f3577b34da6a3ce929d0e0e4736');
    expect(parseTraceparent('garbage')).toBeUndefined();
    expect(parseTraceparent(undefined)).toBeUndefined();
  });

  it('propagates request context through async scopes', async () => {
    const context = buildContext({ requestId: 'r1', correlationId: 'c1', serviceName: 'svc', instanceId: 'i1' });
    await runWithContext(context, async () => {
      await new Promise((resolve) => setTimeout(resolve, 1));
      expect(getContext()?.requestId).toBe('r1');
    });
    expect(getContext()).toBeUndefined();
  });
});

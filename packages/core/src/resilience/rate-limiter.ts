/**
 * Token bucket rate limiter.
 *
 * Two implementations share one interface:
 * - `InMemoryRateLimiter`: per-process, used for tests and for graceful
 *   degradation when Redis is down (fail-open with a conservative local bucket).
 * - `RedisRateLimiter`: atomic Lua script shared by every gateway instance so
 *   the global limit holds across the horizontal scale-out.
 *
 * Algorithm: token bucket (capacity = burst, refill = rate/second). Token bucket
 * was chosen over a fixed window because it permits short bursts while keeping
 * a hard long-run average, and it has no boundary-spike problem.
 */

export interface RateLimitDecision {
  allowed: boolean;
  limit: number;
  remaining: number;
  retryAfterMs: number;
  resetAtMs: number;
}

export interface TokenBucketConfig {
  /** Sustained tokens per second. */
  ratePerSecond: number;
  /** Maximum bucket capacity (burst). */
  burst: number;
}

export function normalizeBucketConfig(config: TokenBucketConfig): TokenBucketConfig {
  return {
    ratePerSecond: Math.max(0.001, config.ratePerSecond),
    burst: Math.max(1, Math.floor(config.burst)),
  };
}

export function decideBucket(state: { tokens: number; lastRefillMs: number }, config: TokenBucketConfig, cost: number, nowMs: number): { decision: RateLimitDecision; tokens: number } {
  const { ratePerSecond, burst } = normalizeBucketConfig(config);
  const elapsedSeconds = Math.max(0, (nowMs - state.lastRefillMs) / 1000);
  const refilled = Math.min(burst, state.tokens + elapsedSeconds * ratePerSecond);

  if (refilled >= cost) {
    const remaining = refilled - cost;
    return {
      decision: {
        allowed: true,
        limit: burst,
        remaining: Math.floor(remaining),
        retryAfterMs: 0,
        resetAtMs: nowMs + Math.ceil(((burst - remaining) / ratePerSecond) * 1000),
      },
      tokens: remaining,
    };
  }

  const missing = cost - refilled;
  const retryAfterMs = Math.ceil((missing / ratePerSecond) * 1000);
  return {
    decision: {
      allowed: false,
      limit: burst,
      remaining: 0,
      retryAfterMs,
      resetAtMs: nowMs + retryAfterMs,
    },
    tokens: refilled,
  };
}

interface BucketState {
  tokens: number;
  lastRefillMs: number;
}

import { withDeadline } from './deadline.js';

export class InMemoryRateLimiter {
  private readonly buckets = new Map<string, BucketState>();
  private readonly config: TokenBucketConfig;
  private readonly now: () => number;
  private readonly maxKeys: number;

  public constructor(config: TokenBucketConfig, options: { now?: () => number; maxKeys?: number } = {}) {
    this.config = normalizeBucketConfig(config);
    this.now = options.now ?? (() => Date.now());
    this.maxKeys = options.maxKeys ?? 50_000;
  }

  public consume(key: string, cost = 1): RateLimitDecision {
    const nowMs = this.now();
    const existing = this.buckets.get(key) ?? { tokens: this.config.burst, lastRefillMs: nowMs };
    const { decision, tokens } = decideBucket(existing, this.config, cost, nowMs);
    this.buckets.set(key, { tokens, lastRefillMs: nowMs });
    if (this.buckets.size > this.maxKeys) this.evictStale(nowMs);
    return decision;
  }

  public reset(): void {
    this.buckets.clear();
  }

  private evictStale(nowMs: number): void {
    const idleLimit = 60_000;
    for (const [key, state] of this.buckets) {
      if (nowMs - state.lastRefillMs > idleLimit) this.buckets.delete(key);
    }
    if (this.buckets.size <= this.maxKeys) return;
    // Hard bound: drop oldest-inserted entries.
    const excess = this.buckets.size - this.maxKeys;
    let dropped = 0;
    for (const key of this.buckets.keys()) {
      this.buckets.delete(key);
      dropped += 1;
      if (dropped >= excess) break;
    }
  }
}

/**
 * Lua script implementing an atomic token bucket.
 * Arguments: KEYS[1] = bucket key; ARGV = rate/s, burst, now_ms, cost, ttl_ms
 * Returns: {allowed (0|1), remaining, retry_after_ms, reset_at_ms}
 */
export const TOKEN_BUCKET_LUA = `
local key = KEYS[1]
local rate = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])
local now = tonumber(ARGV[3])
local cost = tonumber(ARGV[4])
local ttl = tonumber(ARGV[5])

local data = redis.call('HMGET', key, 'tokens', 'last')
local tokens = tonumber(data[1])
local last = tonumber(data[2])

if tokens == nil or last == nil then
  tokens = burst
  last = now
end

local elapsed = math.max(0, now - last) / 1000.0
tokens = math.min(burst, tokens + elapsed * rate)

local allowed = 0
local retry_after = 0
if tokens >= cost then
  allowed = 1
  tokens = tokens - cost
else
  retry_after = math.ceil(((cost - tokens) / rate) * 1000)
end

redis.call('HSET', key, 'tokens', tostring(tokens), 'last', tostring(now))
redis.call('PEXPIRE', key, ttl)

local reset_at = now + math.ceil(((burst - tokens) / rate) * 1000)
return { allowed, math.floor(tokens), retry_after, reset_at }
`;

export interface RedisLike {
  eval(script: string, numKeys: number, ...args: Array<string | number>): Promise<unknown>;
}

export class RedisRateLimiter {
  private readonly redis: RedisLike;
  private readonly config: TokenBucketConfig;
  private readonly prefix: string;
  private readonly now: () => number;
  private readonly fallback: InMemoryRateLimiter;
  private fallbackActive = false;
  /** Upper bound on a single Redis command, so a hung socket cannot stall a request. */
  private readonly commandTimeoutMs: number;

  public constructor(redis: RedisLike, config: TokenBucketConfig, options: { prefix?: string; now?: () => number; commandTimeoutMs?: number } = {}) {
    this.redis = redis;
    this.commandTimeoutMs = options.commandTimeoutMs ?? 250;
    this.config = normalizeBucketConfig(config);
    this.prefix = options.prefix ?? 'orbit:ratelimit';
    this.now = options.now ?? (() => Date.now());
    this.fallback = new InMemoryRateLimiter(this.config, options.now ? { now: options.now } : {});
  }

  public isDegraded(): boolean {
    return this.fallbackActive;
  }

  public async consume(key: string, cost = 1): Promise<RateLimitDecision> {
    const bucketKey = `${this.prefix}:${key}`;
    const nowMs = this.now();
    try {
      const raw = await withDeadline(
        this.redis.eval(
          TOKEN_BUCKET_LUA,
          1,
          bucketKey,
          String(this.config.ratePerSecond),
          String(this.config.burst),
          String(nowMs),
          String(cost),
          '120000',
        ),
        this.commandTimeoutMs,
        'redis rate-limit eval',
      );
      this.fallbackActive = false;
      const [allowed, remaining, retryAfterMs, resetAtMs] = raw as [number, number, number, number];
      return {
        allowed: allowed === 1,
        limit: this.config.burst,
        remaining: Number(remaining),
        retryAfterMs: Number(retryAfterMs),
        resetAtMs: Number(resetAtMs),
      };
    } catch {
      // Fail-open locally but keep enforcing a per-instance bucket: a Redis
      // outage must degrade the platform, not take it down.
      this.fallbackActive = true;
      return this.fallback.consume(key, cost);
    }
  }

}

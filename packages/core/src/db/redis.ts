/**
 * Redis client factory with explicit failure semantics.
 *
 * The gateway degrades rate limiting locally when Redis is unavailable; the
 * orchestrator refuses to take advisory locks (fail-closed). Both behaviours are
 * expressed by the callers, not baked into this module, which only exposes a
 * healthy/not-healthy signal plus the raw client.
 */
import { Redis, type RedisOptions } from 'ioredis';
import type { Logger } from 'pino';

export interface RedisConfig {
  url: string;
  keyPrefix?: string;
  maxRetriesPerRequest?: number;
  connectTimeoutMs?: number;
}

export function createRedisClient(config: RedisConfig, logger?: Logger, role = 'default'): Redis {
  const options: RedisOptions = {
    lazyConnect: true,
    maxRetriesPerRequest: config.maxRetriesPerRequest ?? 2,
    connectTimeout: config.connectTimeoutMs ?? 5_000,
    enableOfflineQueue: true,
    enableReadyCheck: true,
    retryStrategy: (times: number) => Math.min(500 * times, 5_000),
  };

  const client = new Redis(config.url, options);

  client.on('error', (error: Error) => {
    logger?.warn({ event: 'redis.error', role, err: error }, 'redis client error');
  });
  client.on('reconnecting', () => {
    logger?.warn({ event: 'redis.reconnecting', role }, 'redis reconnecting');
  });
  client.on('ready', () => {
    logger?.info({ event: 'redis.ready', role }, 'redis connection ready');
  });

  return client;
}

export async function connectRedis(client: Redis): Promise<void> {
  if (client.status === 'ready' || client.status === 'connecting') return;
  await client.connect();
}

export async function redisHealth(client: Redis): Promise<{ ok: boolean; latencyMs: number }> {
  const startedAt = Date.now();
  try {
    if (client.status !== 'ready') return { ok: false, latencyMs: Date.now() - startedAt };
    const pong = await client.ping();
    return { ok: pong === 'PONG', latencyMs: Date.now() - startedAt };
  } catch {
    return { ok: false, latencyMs: Date.now() - startedAt };
  }
}

export async function closeRedis(client: Redis | undefined): Promise<void> {
  if (!client) return;
  try {
    await client.quit();
  } catch {
    client.disconnect();
  }
}

/**
 * PostgreSQL access layer.
 *
 * Conventions enforced here:
 * - A single pool per process with bounded size and statement timeout.
 * - `withTransaction` uses READ COMMITTED by default; callers may request
 *   REPEATABLE READ or SERIALIZABLE when a workflow step genuinely needs it.
 * - Slow-query logging is centralised so every service reports the same shape.
 */
import pg from 'pg';
import type { Logger } from 'pino';
import { DependencyUnavailableError } from '../errors.js';

const { Pool } = pg;

export interface DatabaseConfig {
  connectionString: string;
  max?: number;
  statementTimeoutMs?: number;
  idleTimeoutMs?: number;
  connectionTimeoutMs?: number;
  applicationName?: string;
}

export interface Queryable {
  query<T extends pg.QueryResultRow = pg.QueryResultRow>(text: string, params?: readonly unknown[]): Promise<pg.QueryResult<T>>;
}

export class Database {
  public readonly pool: pg.Pool;
  private readonly logger: Logger | undefined;
  private readonly slowQueryMs: number;

  public constructor(config: DatabaseConfig, logger?: Logger) {
    this.pool = new Pool({
      connectionString: config.connectionString,
      max: config.max ?? 20,
      idleTimeoutMillis: config.idleTimeoutMs ?? 30_000,
      connectionTimeoutMillis: config.connectionTimeoutMs ?? 10_000,
      statement_timeout: config.statementTimeoutMs ?? 15_000,
      application_name: config.applicationName ?? 'orbit',
      allowExitOnIdle: false,
    });
    this.logger = logger;
    this.slowQueryMs = 500;

    this.pool.on('error', (error) => {
      this.logger?.error({ event: 'db.pool.error', err: error }, 'idle PostgreSQL client error');
    });
  }

  public async query<T extends pg.QueryResultRow = pg.QueryResultRow>(text: string, params: readonly unknown[] = []): Promise<pg.QueryResult<T>> {
    const startedAt = process.hrtime.bigint();
    try {
      const result = await this.pool.query<T>(text, params as unknown[]);
      this.logSlow(text, startedAt, result.rowCount ?? 0);
      return result;
    } catch (error) {
      const code = (error as { code?: string }).code;
      if (code === 'ECONNREFUSED' || code === '57P03' || code === '08006' || code === '08001') {
        throw new DependencyUnavailableError('postgresql', error);
      }
      throw error;
    }
  }

  public async one<T extends pg.QueryResultRow = pg.QueryResultRow>(text: string, params: readonly unknown[] = []): Promise<T | null> {
    const result = await this.query<T>(text, params);
    return result.rows[0] ?? null;
  }

  public async many<T extends pg.QueryResultRow = pg.QueryResultRow>(text: string, params: readonly unknown[] = []): Promise<T[]> {
    const result = await this.query<T>(text, params);
    return result.rows;
  }

  public async withTransaction<T>(
    fn: (client: pg.PoolClient) => Promise<T>,
    options: { isolation?: 'read committed' | 'repeatable read' | 'serializable' } = {},
  ): Promise<T> {
    const client = await this.pool.connect();
    try {
      await client.query(`BEGIN ISOLATION LEVEL ${(options.isolation ?? 'read committed').toUpperCase()}`);
      const result = await fn(client);
      await client.query('COMMIT');
      return result;
    } catch (error) {
      try {
        await client.query('ROLLBACK');
      } catch (rollbackError) {
        this.logger?.error({ event: 'db.rollback.failed', err: rollbackError }, 'rollback failed');
      }
      throw error;
    } finally {
      client.release();
    }
  }

  public async healthCheck(): Promise<{ ok: boolean; latencyMs: number }> {
    const startedAt = Date.now();
    try {
      await this.pool.query('SELECT 1');
      return { ok: true, latencyMs: Date.now() - startedAt };
    } catch {
      return { ok: false, latencyMs: Date.now() - startedAt };
    }
  }

  public async stats(): Promise<{ total: number; idle: number; waiting: number }> {
    return { total: this.pool.totalCount, idle: this.pool.idleCount, waiting: this.pool.waitingCount };
  }

  public async close(): Promise<void> {
    await this.pool.end();
  }

  private logSlow(text: string, startedAt: bigint, rowCount: number): void {
    const durationMs = Number(process.hrtime.bigint() - startedAt) / 1_000_000;
    if (durationMs < this.slowQueryMs) return;
    this.logger?.warn(
      { event: 'db.slow_query', duration_ms: Math.round(durationMs), row_count: rowCount, query: text.slice(0, 240).replace(/\s+/g, ' ') },
      'slow query detected',
    );
  }
}

/** Escapes a SQL LIKE/ILIKE pattern so user input cannot inject wildcards. */
export function escapeLike(value: string): string {
  return value.replace(/[\\%_]/g, (match) => `\\${match}`);
}

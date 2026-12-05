/**
 * Minimal, deterministic SQL migration runner shared by the three Node services.
 *
 * Why not a full ORM/migration library: the schema is plain PostgreSQL with
 * extensions, partial indexes and check constraints. A 120-line runner that
 * applies .sql files in lexical order inside a transaction, records a checksum
 * and refuses to run when an already-applied file changed is easier to audit
 * than a generated migration chain — and it keeps the DDL readable.
 */
import { createHash } from 'node:crypto';
import { readdir, readFile } from 'node:fs/promises';
import path from 'node:path';
import type { Database } from './database.js';

export interface MigrationResult {
  applied: string[];
  skipped: string[];
  durationMs: number;
}

/** Stable advisory-lock id for the ORBIT migration runner ("ORBT" in ASCII). */
const MIGRATION_LOCK_ID = 0x4f524254;

const BOOKKEEPING_DDL = `
CREATE TABLE IF NOT EXISTS schema_migrations (
    id              TEXT PRIMARY KEY,
    checksum        TEXT NOT NULL,
    applied_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    duration_ms     INTEGER NOT NULL DEFAULT 0
);
`;

function checksumOf(sql: string): string {
  return createHash('sha256').update(sql).digest('hex').slice(0, 32);
}

export async function runMigrations(database: Database, directory: string): Promise<MigrationResult> {
  const startedAt = Date.now();

  // Migrations from several processes (gateway, registry, orchestrator) may run
  // concurrently against the same database. A PostgreSQL advisory lock
  // serialises them: without it, two concurrent `CREATE TABLE IF NOT EXISTS`
  // statements can race on the catalog and fail with a duplicate pg_type key.
  const client = await database.pool.connect();
  try {
    await client.query('SELECT pg_advisory_lock($1)', [MIGRATION_LOCK_ID]);
    await client.query(BOOKKEEPING_DDL);

    const files = (await readdir(directory)).filter((file) => file.endsWith('.sql')).sort();
    const existing = await client.query<{ id: string; checksum: string }>('SELECT id, checksum FROM schema_migrations');
    const appliedMap = new Map(existing.rows.map((row) => [row.id, row.checksum]));

    const applied: string[] = [];
    const skipped: string[] = [];

    for (const file of files) {
      const fullPath = path.join(directory, file);
      const sql = await readFile(fullPath, 'utf8');
      const checksum = checksumOf(sql);
      const previous = appliedMap.get(file);

      if (previous !== undefined) {
        if (previous !== checksum) {
          throw new Error(
            `Migration "${file}" changed after being applied (expected checksum ${previous}, found ${checksum}). ` +
              'Create a new migration file instead of editing an applied one.',
          );
        }
        skipped.push(file);
        continue;
      }

      const fileStartedAt = Date.now();
      await client.query('BEGIN');
      try {
        await client.query(sql);
        await client.query('INSERT INTO schema_migrations (id, checksum, duration_ms) VALUES ($1, $2, $3)', [file, checksum, Date.now() - fileStartedAt]);
        await client.query('COMMIT');
      } catch (error) {
        await client.query('ROLLBACK').catch(() => undefined);
        throw error;
      }
      applied.push(file);
    }

    return { applied, skipped, durationMs: Date.now() - startedAt };
  } finally {
    await client.query('SELECT pg_advisory_unlock($1)', [MIGRATION_LOCK_ID]).catch(() => undefined);
    client.release();
  }
}

/** Applies an inline DDL block (used by integration tests for ephemeral schemas). */
export async function applySql(database: Database, sql: string): Promise<void> {
  await database.query(sql);
}

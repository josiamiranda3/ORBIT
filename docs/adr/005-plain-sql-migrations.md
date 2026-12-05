# ADR 005 - Plain SQL migrations with checksums

## Context

The schema uses PostgreSQL-specific features: partial unique indexes, JSONB, check
constraints, FILTER, advisory locks. An ORM-generated migration chain would
obscure most of it.

## Decision

Numbered .sql files applied in lexical order by a ~120-line runner that:

* records each file's id and checksum in schema_migrations,
* refuses to run if an applied file's checksum changed,
* wraps each file in a transaction,
* serialises concurrent runners with a PostgreSQL advisory lock.

## Consequences

**Positive**

* The DDL is exactly what a reviewer reads in the database.
* Immutable migrations: editing an applied file is a hard error, never silent
  divergence between environments.
* No ORM dependency for schema management.

**Negative**

* Hand-written down-migrations (not implemented; the policy is additive-first,
  never destructive-in-place).
* The runner is custom code that must itself be tested (it is, through the
  integration suite and the advisory-lock fix).

## Incident that motivated the lock

Two services starting simultaneously both ran CREATE TABLE IF NOT EXISTS and
one failed with duplicate key value violates unique constraint
"pg_type_typname_nsp_index" - catalog creation is not atomic. The advisory lock
fixed it.

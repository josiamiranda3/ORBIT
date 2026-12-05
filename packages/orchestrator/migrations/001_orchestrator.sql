-- ---------------------------------------------------------------------------
-- Migration 001 — Orchestration, Saga and shared infrastructure schema
-- Owner: orchestrator process (workflows, sagas, outbox, audit).
-- ---------------------------------------------------------------------------

CREATE EXTENSION IF NOT EXISTS "pgcrypto";

-- ---------------------------------------------------------------------------
-- Workflow definitions: declarative, validated JSON. No arbitrary code.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS workflow_definitions (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name            TEXT NOT NULL,
    version         INTEGER NOT NULL DEFAULT 1,
    description     TEXT,
    definition      JSONB NOT NULL,
    checksum        TEXT NOT NULL,
    is_active       BOOLEAN NOT NULL DEFAULT TRUE,
    created_by      TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT workflow_definitions_version_positive CHECK (version >= 1),
    CONSTRAINT workflow_definitions_name_format CHECK (name ~ '^[a-z][a-z0-9_.-]{1,63}$')
);
CREATE UNIQUE INDEX IF NOT EXISTS workflow_definitions_name_version_key
    ON workflow_definitions (name, version);
CREATE INDEX IF NOT EXISTS workflow_definitions_active_idx
    ON workflow_definitions (name, version DESC) WHERE is_active = TRUE;

CREATE TABLE IF NOT EXISTS workflow_executions (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    workflow_name       TEXT NOT NULL,
    workflow_version    INTEGER NOT NULL,
    definition_id       UUID NOT NULL REFERENCES workflow_definitions (id) ON DELETE RESTRICT,
    status              TEXT NOT NULL DEFAULT 'CREATED',
    correlation_id      TEXT NOT NULL,
    idempotency_key     TEXT,
    input               JSONB NOT NULL DEFAULT '{}'::jsonb,
    context             JSONB NOT NULL DEFAULT '{}'::jsonb,
    result              JSONB,
    failure             JSONB,
    current_step        TEXT,
    attempt             INTEGER NOT NULL DEFAULT 0,
    saga_execution_id   UUID,
    started_at          TIMESTAMPTZ,
    completed_at        TIMESTAMPTZ,
    deadline_at         TIMESTAMPTZ,
    cancel_requested_at TIMESTAMPTZ,
    heartbeat_at        TIMESTAMPTZ,
    owner_instance      TEXT,
    created_by          TEXT,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    version_lock        INTEGER NOT NULL DEFAULT 0,
    CONSTRAINT workflow_executions_status_valid
        CHECK (status IN ('CREATED','PENDING','RUNNING','WAITING','COMPENSATING','COMPLETED','FAILED','CANCELLED')),
    CONSTRAINT workflow_executions_version_positive CHECK (workflow_version >= 1)
);
CREATE INDEX IF NOT EXISTS workflow_executions_status_idx
    ON workflow_executions (status, created_at DESC);
CREATE INDEX IF NOT EXISTS workflow_executions_correlation_idx
    ON workflow_executions (correlation_id);
CREATE INDEX IF NOT EXISTS workflow_executions_workflow_idx
    ON workflow_executions (workflow_name, created_at DESC);
-- Recovery query: executions left active by a dead orchestrator instance.
CREATE INDEX IF NOT EXISTS workflow_executions_recovery_idx
    ON workflow_executions (status, heartbeat_at)
    WHERE status IN ('RUNNING','PENDING','WAITING','COMPENSATING');
-- At most one active execution per idempotency key (null keys are not indexed).
CREATE UNIQUE INDEX IF NOT EXISTS workflow_executions_idempotency_key
    ON workflow_executions (idempotency_key) WHERE idempotency_key IS NOT NULL;

CREATE TABLE IF NOT EXISTS workflow_steps (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    execution_id        UUID NOT NULL REFERENCES workflow_executions (id) ON DELETE CASCADE,
    step_name           TEXT NOT NULL,
    step_type           TEXT NOT NULL,
    service_name        TEXT,
    operation           TEXT,
    status              TEXT NOT NULL DEFAULT 'PENDING',
    sequence            INTEGER NOT NULL DEFAULT 0,
    attempt             INTEGER NOT NULL DEFAULT 0,
    max_attempts        INTEGER NOT NULL DEFAULT 3,
    input               JSONB NOT NULL DEFAULT '{}'::jsonb,
    output              JSONB,
    error               JSONB,
    compensation        JSONB,
    dependency_names    TEXT[] NOT NULL DEFAULT '{}',
    started_at          TIMESTAMPTZ,
    completed_at        TIMESTAMPTZ,
    duration_ms         INTEGER,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT workflow_steps_status_valid
        CHECK (status IN ('PENDING','RUNNING','SUCCEEDED','FAILED','SKIPPED','COMPENSATED','COMPENSATION_FAILED','CANCELLED')),
    CONSTRAINT workflow_steps_type_valid CHECK (step_type IN ('SERVICE_CALL','SAGA','PARALLEL','CONDITION','NOOP'))
);
CREATE UNIQUE INDEX IF NOT EXISTS workflow_steps_execution_step_key
    ON workflow_steps (execution_id, step_name);
CREATE INDEX IF NOT EXISTS workflow_steps_execution_idx
    ON workflow_steps (execution_id, sequence);

-- ---------------------------------------------------------------------------
-- Saga orchestration
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS saga_executions (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    execution_id        UUID REFERENCES workflow_executions (id) ON DELETE SET NULL,
    saga_name           TEXT NOT NULL,
    workflow_name       TEXT NOT NULL,
    status              TEXT NOT NULL DEFAULT 'STARTED',
    correlation_id      TEXT NOT NULL,
    context             JSONB NOT NULL DEFAULT '{}'::jsonb,
    failed_step         TEXT,
    failure             JSONB,
    compensation_status TEXT,
    started_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at        TIMESTAMPTZ,
    deadline_at         TIMESTAMPTZ,
    recovery_attempts   INTEGER NOT NULL DEFAULT 0,
    last_recovery_at    TIMESTAMPTZ,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    version_lock        INTEGER NOT NULL DEFAULT 0,
    CONSTRAINT saga_executions_status_valid
        CHECK (status IN ('STARTED','RUNNING','COMPENSATING','COMPENSATED','COMPLETED','FAILED','COMPENSATION_FAILED','CANCELLED')),
    CONSTRAINT saga_compensation_status_valid
        CHECK (compensation_status IS NULL OR compensation_status IN ('PENDING','IN_PROGRESS','COMPLETED','FAILED','PARTIAL'))
);
CREATE INDEX IF NOT EXISTS saga_executions_status_idx ON saga_executions (status, created_at DESC);
CREATE INDEX IF NOT EXISTS saga_executions_execution_idx ON saga_executions (execution_id);
CREATE INDEX IF NOT EXISTS saga_executions_recovery_idx
    ON saga_executions (status, updated_at)
    WHERE status IN ('STARTED','RUNNING','COMPENSATING','COMPENSATION_FAILED');

CREATE TABLE IF NOT EXISTS saga_steps (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    saga_id             UUID NOT NULL REFERENCES saga_executions (id) ON DELETE CASCADE,
    step_name           TEXT NOT NULL,
    sequence            INTEGER NOT NULL,
    service_name        TEXT NOT NULL,
    operation           TEXT NOT NULL,
    status              TEXT NOT NULL DEFAULT 'PENDING',
    attempt             INTEGER NOT NULL DEFAULT 0,
    request_payload     JSONB NOT NULL DEFAULT '{}'::jsonb,
    response_payload    JSONB,
    compensation_operation TEXT,
    compensation_payload   JSONB,
    compensation_status TEXT NOT NULL DEFAULT 'NONE',
    compensation_attempt   INTEGER NOT NULL DEFAULT 0,
    error               JSONB,
    started_at          TIMESTAMPTZ,
    completed_at        TIMESTAMPTZ,
    duration_ms         INTEGER,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT saga_steps_status_valid
        CHECK (status IN ('PENDING','RUNNING','COMPLETED','FAILED','COMPENSATED','COMPENSATION_FAILED','SKIPPED')),
    CONSTRAINT saga_steps_compensation_status_valid
        CHECK (compensation_status IN ('NONE','PENDING','IN_PROGRESS','COMPLETED','FAILED','NOT_REQUIRED'))
);
CREATE UNIQUE INDEX IF NOT EXISTS saga_steps_saga_step_key ON saga_steps (saga_id, step_name);
CREATE INDEX IF NOT EXISTS saga_steps_saga_seq_idx ON saga_steps (saga_id, sequence);

CREATE TABLE IF NOT EXISTS compensation_records (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    saga_id             UUID NOT NULL REFERENCES saga_executions (id) ON DELETE CASCADE,
    saga_step_id        UUID REFERENCES saga_steps (id) ON DELETE SET NULL,
    step_name           TEXT NOT NULL,
    service_name        TEXT NOT NULL,
    operation           TEXT NOT NULL,
    status              TEXT NOT NULL DEFAULT 'PENDING',
    attempt             INTEGER NOT NULL DEFAULT 1,
    request_payload     JSONB NOT NULL DEFAULT '{}'::jsonb,
    response_payload    JSONB,
    error               JSONB,
    idempotency_key     TEXT NOT NULL,
    started_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at        TIMESTAMPTZ,
    duration_ms         INTEGER,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT compensation_records_status_valid
        CHECK (status IN ('PENDING','SUCCEEDED','FAILED','SKIPPED'))
);
CREATE INDEX IF NOT EXISTS compensation_records_saga_idx ON compensation_records (saga_id, created_at);
CREATE UNIQUE INDEX IF NOT EXISTS compensation_records_idempotency_key
    ON compensation_records (idempotency_key);

-- ---------------------------------------------------------------------------
-- Transactional outbox (events whose publication depends on a DB commit)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS outbox_events (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    event_id            UUID NOT NULL,
    event_type          TEXT NOT NULL,
    event_version       INTEGER NOT NULL DEFAULT 1,
    exchange            TEXT NOT NULL,
    routing_key         TEXT NOT NULL,
    producer            TEXT NOT NULL,
    correlation_id      TEXT NOT NULL,
    causation_id        TEXT,
    payload             JSONB NOT NULL,
    headers             JSONB NOT NULL DEFAULT '{}'::jsonb,
    status              TEXT NOT NULL DEFAULT 'PENDING',
    attempts            INTEGER NOT NULL DEFAULT 0,
    max_attempts        INTEGER NOT NULL DEFAULT 10,
    next_attempt_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- Lease taken by the dispatcher that claimed the row. A crashed dispatcher
    -- leaves a lease that expires, so the event is retried by another instance
    -- instead of being stuck forever.
    locked_until        TIMESTAMPTZ,
    locked_by           TEXT,
    last_error          TEXT,
    published_at        TIMESTAMPTZ,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT outbox_events_status_valid
        CHECK (status IN ('PENDING','DISPATCHING','PUBLISHED','FAILED','DISCARDED'))
);
CREATE UNIQUE INDEX IF NOT EXISTS outbox_events_event_key ON outbox_events (event_id);
CREATE INDEX IF NOT EXISTS outbox_events_dispatch_idx
    ON outbox_events (status, next_attempt_at) WHERE status IN ('PENDING','DISPATCHING');

-- ---------------------------------------------------------------------------
-- Idempotent consumer ledger
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS processed_messages (
    id                  BIGSERIAL PRIMARY KEY,
    consumer            TEXT NOT NULL,
    message_id          TEXT NOT NULL,
    event_type          TEXT NOT NULL,
    correlation_id      TEXT,
    processed_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at          TIMESTAMPTZ NOT NULL DEFAULT now() + interval '7 days'
);
CREATE UNIQUE INDEX IF NOT EXISTS processed_messages_consumer_message_key
    ON processed_messages (consumer, message_id);
CREATE INDEX IF NOT EXISTS processed_messages_expiry_idx ON processed_messages (expires_at);

-- ---------------------------------------------------------------------------
-- Distributed event log (audit trail of everything published/consumed)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS distributed_events (
    id                  BIGSERIAL PRIMARY KEY,
    event_id            UUID NOT NULL,
    event_type          TEXT NOT NULL,
    event_version       INTEGER NOT NULL DEFAULT 1,
    producer            TEXT NOT NULL,
    correlation_id      TEXT NOT NULL,
    causation_id        TEXT,
    direction           TEXT NOT NULL,
    payload             JSONB NOT NULL DEFAULT '{}'::jsonb,
    occurred_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    recorded_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT distributed_events_direction_valid CHECK (direction IN ('PUBLISHED','CONSUMED'))
);
CREATE UNIQUE INDEX IF NOT EXISTS distributed_events_event_direction_key
    ON distributed_events (event_id, direction);
CREATE INDEX IF NOT EXISTS distributed_events_correlation_idx
    ON distributed_events (correlation_id, recorded_at);

-- ---------------------------------------------------------------------------
-- Centralised audit log (security-relevant operations, append-only)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS audit_logs (
    id              BIGSERIAL PRIMARY KEY,
    actor_id        TEXT,
    actor_type      TEXT NOT NULL DEFAULT 'USER',
    actor_role      TEXT,
    action          TEXT NOT NULL,
    resource_type   TEXT NOT NULL,
    resource_id     TEXT,
    outcome         TEXT NOT NULL DEFAULT 'SUCCESS',
    request_id      TEXT,
    correlation_id  TEXT,
    trace_id        TEXT,
    source_ip       TEXT,
    user_agent      TEXT,
    changes         JSONB,
    metadata        JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT audit_logs_actor_type_valid CHECK (actor_type IN ('USER','SERVICE','SYSTEM')),
    CONSTRAINT audit_logs_outcome_valid CHECK (outcome IN ('SUCCESS','FAILURE','DENIED'))
);
CREATE INDEX IF NOT EXISTS audit_logs_created_at_idx ON audit_logs (created_at DESC);
CREATE INDEX IF NOT EXISTS audit_logs_actor_idx ON audit_logs (actor_id, created_at DESC);
CREATE INDEX IF NOT EXISTS audit_logs_resource_idx ON audit_logs (resource_type, resource_id);

-- ---------------------------------------------------------------------------
-- Schema migration bookkeeping for the plain-SQL migration runner
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS schema_migrations (
    id              TEXT PRIMARY KEY,
    checksum        TEXT NOT NULL,
    applied_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    duration_ms     INTEGER NOT NULL DEFAULT 0
);

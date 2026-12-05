-- ---------------------------------------------------------------------------
-- Migration 001 — Service Registry schema
-- Owner: service-registry process. No other process writes these tables.
-- ---------------------------------------------------------------------------

CREATE EXTENSION IF NOT EXISTS "pgcrypto";

CREATE TABLE IF NOT EXISTS services (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name            TEXT NOT NULL,
    display_name    TEXT,
    description     TEXT,
    owner           TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT services_name_format CHECK (name ~ '^[a-z][a-z0-9-]{1,62}$')
);
CREATE UNIQUE INDEX IF NOT EXISTS services_name_key ON services (name);

CREATE TABLE IF NOT EXISTS service_instances (
    id                      UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    service_name            TEXT NOT NULL REFERENCES services (name) ON DELETE CASCADE ON UPDATE CASCADE,
    instance_id             TEXT NOT NULL,
    host                    TEXT NOT NULL,
    port                    INTEGER NOT NULL,
    protocol                TEXT NOT NULL DEFAULT 'http',
    base_path               TEXT NOT NULL DEFAULT '',
    version                 TEXT NOT NULL DEFAULT '1.0.0',
    weight                  INTEGER NOT NULL DEFAULT 1,
    health_status           TEXT NOT NULL DEFAULT 'UNKNOWN',
    health_checked_at       TIMESTAMPTZ,
    consecutive_failures    INTEGER NOT NULL DEFAULT 0,
    consecutive_successes   INTEGER NOT NULL DEFAULT 0,
    last_latency_ms         INTEGER,
    metadata                JSONB NOT NULL DEFAULT '{}'::jsonb,
    health_check_path       TEXT NOT NULL DEFAULT '/health',
    registered_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_heartbeat_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at              TIMESTAMPTZ NOT NULL,
    status                  TEXT NOT NULL DEFAULT 'ACTIVE',
    deregistered_at         TIMESTAMPTZ,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT service_instances_port_range CHECK (port BETWEEN 1 AND 65535),
    CONSTRAINT service_instances_weight_positive CHECK (weight BETWEEN 1 AND 1000),
    CONSTRAINT service_instances_health_status_valid
        CHECK (health_status IN ('HEALTHY', 'DEGRADED', 'UNHEALTHY', 'UNKNOWN')),
    CONSTRAINT service_instances_status_valid
        CHECK (status IN ('ACTIVE', 'EXPIRED', 'DEREGISTERED')),
    CONSTRAINT service_instances_protocol_valid CHECK (protocol IN ('http', 'https')),
    CONSTRAINT service_instances_version_nonempty CHECK (length(version) > 0)
);

-- One registration per (service, instance). Re-registering the same instance
-- refreshes the existing row instead of creating a duplicate.
CREATE UNIQUE INDEX IF NOT EXISTS service_instances_service_instance_key
    ON service_instances (service_name, instance_id);

-- Discovery query: healthy, active, non-expired instances of a service.
CREATE INDEX IF NOT EXISTS service_instances_discovery_idx
    ON service_instances (service_name, health_status, status, expires_at);

CREATE INDEX IF NOT EXISTS service_instances_expiry_idx
    ON service_instances (expires_at) WHERE status = 'ACTIVE';

CREATE TABLE IF NOT EXISTS service_health_checks (
    id                      BIGSERIAL PRIMARY KEY,
    instance_id             UUID NOT NULL REFERENCES service_instances (id) ON DELETE CASCADE,
    service_name            TEXT NOT NULL,
    status                  TEXT NOT NULL,
    latency_ms              INTEGER,
    http_status             INTEGER,
    error                   TEXT,
    consecutive_failures    INTEGER NOT NULL DEFAULT 0,
    checked_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT service_health_checks_status_valid
        CHECK (status IN ('HEALTHY', 'DEGRADED', 'UNHEALTHY', 'UNKNOWN'))
);

CREATE INDEX IF NOT EXISTS service_health_checks_instance_time_idx
    ON service_health_checks (instance_id, checked_at DESC);

-- Retention helper: keep the table bounded (used by the registry janitor).
CREATE INDEX IF NOT EXISTS service_health_checks_checked_at_idx
    ON service_health_checks (checked_at);

CREATE TABLE IF NOT EXISTS registry_events (
    id              BIGSERIAL PRIMARY KEY,
    event_type      TEXT NOT NULL,
    service_name    TEXT NOT NULL,
    instance_id     UUID,
    payload         JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS registry_events_created_at_idx ON registry_events (created_at DESC);

-- ---------------------------------------------------------------------------
-- Migration 001 — API Gateway schema (identity, clients, routes, idempotency)
-- Owner: api-gateway process.
-- ---------------------------------------------------------------------------

CREATE EXTENSION IF NOT EXISTS "pgcrypto";

CREATE TABLE IF NOT EXISTS users (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    email           TEXT NOT NULL,
    password_hash   TEXT NOT NULL,
    role            TEXT NOT NULL DEFAULT 'VIEWER',
    display_name    TEXT,
    token_version   INTEGER NOT NULL DEFAULT 0,
    is_active       BOOLEAN NOT NULL DEFAULT TRUE,
    last_login_at   TIMESTAMPTZ,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT users_email_format CHECK (email ~* '^[^@\s]+@[^@\s]+\.[^@\s]+$'),
    CONSTRAINT users_role_valid CHECK (role IN ('ADMIN', 'OPERATOR', 'SERVICE', 'VIEWER'))
);
CREATE UNIQUE INDEX IF NOT EXISTS users_email_key ON users (lower(email));

CREATE TABLE IF NOT EXISTS clients (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    client_id       TEXT NOT NULL,
    name            TEXT NOT NULL,
    kind            TEXT NOT NULL DEFAULT 'EXTERNAL',
    contact_email   TEXT,
    is_active       BOOLEAN NOT NULL DEFAULT TRUE,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT clients_kind_valid CHECK (kind IN ('EXTERNAL', 'INTERNAL')),
    CONSTRAINT clients_client_id_format CHECK (client_id ~ '^[a-z0-9][a-z0-9_-]{2,63}$')
);
CREATE UNIQUE INDEX IF NOT EXISTS clients_client_id_key ON clients (client_id);

CREATE TABLE IF NOT EXISTS api_keys (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    client_id           UUID NOT NULL REFERENCES clients (id) ON DELETE CASCADE,
    name                TEXT NOT NULL,
    key_prefix          TEXT NOT NULL,
    key_hash            TEXT NOT NULL,
    role                TEXT NOT NULL DEFAULT 'SERVICE',
    scopes              TEXT[] NOT NULL DEFAULT '{}',
    rate_limit_rps      INTEGER,
    rate_limit_burst    INTEGER,
    last_used_at        TIMESTAMPTZ,
    expires_at          TIMESTAMPTZ,
    revoked_at          TIMESTAMPTZ,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT api_keys_role_valid CHECK (role IN ('ADMIN', 'OPERATOR', 'SERVICE', 'VIEWER')),
    CONSTRAINT api_keys_prefix_len CHECK (length(key_prefix) = 8)
);
CREATE UNIQUE INDEX IF NOT EXISTS api_keys_hash_key ON api_keys (key_hash);
CREATE INDEX IF NOT EXISTS api_keys_prefix_idx ON api_keys (key_prefix) WHERE revoked_at IS NULL;

CREATE TABLE IF NOT EXISTS refresh_tokens (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id         UUID NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    token_hash      TEXT NOT NULL,
    issued_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at      TIMESTAMPTZ NOT NULL,
    revoked_at      TIMESTAMPTZ,
    replaced_by     UUID,
    user_agent      TEXT,
    ip_address      TEXT,
    CONSTRAINT refresh_tokens_expiry_after_issue CHECK (expires_at > issued_at)
);
CREATE UNIQUE INDEX IF NOT EXISTS refresh_tokens_hash_key ON refresh_tokens (token_hash);
CREATE INDEX IF NOT EXISTS refresh_tokens_user_idx ON refresh_tokens (user_id) WHERE revoked_at IS NULL;

CREATE TABLE IF NOT EXISTS routes (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name                TEXT NOT NULL,
    path_prefix         TEXT NOT NULL,
    target_service      TEXT NOT NULL,
    methods             TEXT[] NOT NULL DEFAULT ARRAY['GET','POST','PUT','PATCH','DELETE'],
    strip_prefix        BOOLEAN NOT NULL DEFAULT FALSE,
    rewrite_path        TEXT,
    api_version         TEXT NOT NULL DEFAULT 'v1',
    load_balancer       TEXT NOT NULL DEFAULT 'ROUND_ROBIN',
    timeout_ms          INTEGER NOT NULL DEFAULT 5000,
    retry_policy        JSONB NOT NULL DEFAULT '{"maxAttempts":2,"initialDelayMs":50,"maxDelayMs":500}'::jsonb,
    rate_limit          JSONB,
    auth_required       BOOLEAN NOT NULL DEFAULT TRUE,
    required_permission TEXT,
    is_active           BOOLEAN NOT NULL DEFAULT TRUE,
    created_by          TEXT,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT routes_path_prefix_format CHECK (path_prefix ~ '^/[A-Za-z0-9/_{}.:-]*$'),
    CONSTRAINT routes_load_balancer_valid
        CHECK (load_balancer IN ('ROUND_ROBIN', 'WEIGHTED_ROUND_ROBIN', 'LEAST_CONNECTIONS')),
    CONSTRAINT routes_timeout_range CHECK (timeout_ms BETWEEN 50 AND 120000),
    CONSTRAINT routes_target_service_format CHECK (target_service ~ '^[a-z][a-z0-9-]{1,62}$')
);
CREATE UNIQUE INDEX IF NOT EXISTS routes_prefix_methods_key ON routes (path_prefix, target_service, api_version);
CREATE INDEX IF NOT EXISTS routes_active_idx ON routes (is_active, path_prefix);

CREATE TABLE IF NOT EXISTS idempotency_keys (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    scope           TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash    TEXT NOT NULL,
    status          TEXT NOT NULL DEFAULT 'IN_PROGRESS',
    response_status INTEGER,
    response_body   JSONB,
    locked_until    TIMESTAMPTZ,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT idempotency_status_valid CHECK (status IN ('IN_PROGRESS', 'COMPLETED', 'FAILED'))
);
CREATE UNIQUE INDEX IF NOT EXISTS idempotency_scope_key ON idempotency_keys (scope, idempotency_key);
CREATE INDEX IF NOT EXISTS idempotency_expiry_idx ON idempotency_keys (created_at);

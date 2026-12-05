
CREATE EXTENSION IF NOT EXISTS "pgcrypto";

CREATE TABLE IF NOT EXISTS stock (
    sku                 TEXT PRIMARY KEY,
    name                TEXT NOT NULL,
    available_quantity  INTEGER NOT NULL DEFAULT 0 CHECK (available_quantity >= 0),
    reserved_quantity   INTEGER NOT NULL DEFAULT 0 CHECK (reserved_quantity >= 0),
    unit_price_cents    BIGINT NOT NULL CHECK (unit_price_cents > 0),
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS reservations (
    id                UUID PRIMARY KEY,
    order_id          TEXT NOT NULL,
    status            TEXT NOT NULL DEFAULT 'ACTIVE',
    idempotency_key   TEXT,
    correlation_id    TEXT,
    expires_at        DOUBLE PRECISION,
    confirmed_at      TIMESTAMPTZ,
    released_at       TIMESTAMPTZ,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT reservations_status_valid CHECK (status IN ('ACTIVE', 'CONFIRMED', 'RELEASED', 'EXPIRED'))
);

-- One active reservation per order: the database, not the application, is the
-- final guard against duplicate reservations under a race.
CREATE UNIQUE INDEX IF NOT EXISTS reservations_active_order_key
    ON reservations (order_id) WHERE status = 'ACTIVE';

CREATE UNIQUE INDEX IF NOT EXISTS reservations_idempotency_key
    ON reservations (idempotency_key) WHERE idempotency_key IS NOT NULL;

CREATE INDEX IF NOT EXISTS reservations_order_idx ON reservations (order_id);
CREATE INDEX IF NOT EXISTS reservations_status_idx ON reservations (status, created_at DESC);

CREATE TABLE IF NOT EXISTS reservation_items (
    id                UUID PRIMARY KEY,
    reservation_id    UUID NOT NULL REFERENCES reservations (id) ON DELETE CASCADE,
    sku               TEXT NOT NULL REFERENCES stock (sku) ON DELETE RESTRICT,
    quantity          INTEGER NOT NULL CHECK (quantity > 0),
    unit_price_cents  BIGINT NOT NULL CHECK (unit_price_cents > 0)
);

CREATE INDEX IF NOT EXISTS reservation_items_reservation_idx ON reservation_items (reservation_id);
CREATE INDEX IF NOT EXISTS reservation_items_sku_idx ON reservation_items (sku);

CREATE TABLE IF NOT EXISTS outbox_events (
    id                UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    event_id          UUID NOT NULL UNIQUE,
    event_type        TEXT NOT NULL,
    event_version     INTEGER NOT NULL DEFAULT 1,
    exchange          TEXT NOT NULL,
    routing_key       TEXT NOT NULL,
    producer          TEXT NOT NULL,
    correlation_id    TEXT NOT NULL,
    causation_id      TEXT,
    payload           JSONB NOT NULL,
    headers           JSONB NOT NULL DEFAULT '{}'::jsonb,
    status            TEXT NOT NULL DEFAULT 'PENDING',
    attempts          INTEGER NOT NULL DEFAULT 0,
    max_attempts      INTEGER NOT NULL DEFAULT 10,
    next_attempt_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    locked_until      TIMESTAMPTZ,
    locked_by         TEXT,
    last_error        TEXT,
    published_at      TIMESTAMPTZ,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT inventory_outbox_status_valid CHECK (status IN ('PENDING', 'DISPATCHING', 'PUBLISHED', 'FAILED', 'DISCARDED'))
);

CREATE INDEX IF NOT EXISTS inventory_outbox_dispatch_idx
    ON outbox_events (status, next_attempt_at) WHERE status IN ('PENDING','DISPATCHING');

CREATE TABLE IF NOT EXISTS processed_messages (
    id                BIGSERIAL PRIMARY KEY,
    consumer          TEXT NOT NULL,
    message_id        TEXT NOT NULL,
    event_type        TEXT NOT NULL,
    correlation_id    TEXT,
    processed_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at        TIMESTAMPTZ NOT NULL DEFAULT now() + interval '7 days'
);

CREATE UNIQUE INDEX IF NOT EXISTS inventory_processed_messages_key
    ON processed_messages (consumer, message_id);

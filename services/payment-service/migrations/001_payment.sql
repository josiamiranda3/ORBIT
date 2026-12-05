
CREATE EXTENSION IF NOT EXISTS "pgcrypto";

CREATE TABLE IF NOT EXISTS payments (
    id                UUID PRIMARY KEY,
    order_id          TEXT NOT NULL,
    amount_cents      BIGINT NOT NULL CHECK (amount_cents > 0),
    currency          CHAR(3) NOT NULL,
    method            TEXT NOT NULL DEFAULT 'CARD',
    status            TEXT NOT NULL DEFAULT 'CONFIRMED',
    customer_email    TEXT,
    idempotency_key   TEXT,
    failure_code      TEXT,
    correlation_id    TEXT,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT payments_status_valid CHECK (status IN ('CONFIRMED', 'REJECTED', 'REFUNDED')),
    CONSTRAINT payments_method_valid CHECK (method IN ('CARD', 'PIX', 'BOLETO', 'WALLET'))
);

-- One payment per (order, idempotency key). Two concurrent retries therefore
-- produce exactly one payment.
CREATE UNIQUE INDEX IF NOT EXISTS payments_order_idempotency_key
    ON payments (order_id, idempotency_key)
    WHERE idempotency_key IS NOT NULL;

CREATE INDEX IF NOT EXISTS payments_order_idx ON payments (order_id);
CREATE INDEX IF NOT EXISTS payments_status_idx ON payments (status, created_at DESC);

CREATE TABLE IF NOT EXISTS payment_items (
    id                UUID PRIMARY KEY,
    payment_id        UUID NOT NULL REFERENCES payments (id) ON DELETE CASCADE,
    sku               TEXT NOT NULL,
    quantity          INTEGER NOT NULL CHECK (quantity > 0),
    unit_price_cents  BIGINT NOT NULL CHECK (unit_price_cents > 0)
);

CREATE INDEX IF NOT EXISTS payment_items_payment_idx ON payment_items (payment_id);

CREATE TABLE IF NOT EXISTS refunds (
    id                UUID PRIMARY KEY,
    payment_id        UUID NOT NULL REFERENCES payments (id) ON DELETE CASCADE,
    amount_cents      BIGINT NOT NULL CHECK (amount_cents > 0),
    reason            TEXT NOT NULL DEFAULT 'saga-compensation',
    status            TEXT NOT NULL DEFAULT 'SUCCEEDED',
    correlation_id    TEXT,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT refunds_status_valid CHECK (status IN ('SUCCEEDED', 'FAILED'))
);

-- At most one refund per payment: compensation is idempotent by construction.
CREATE UNIQUE INDEX IF NOT EXISTS refunds_payment_key ON refunds (payment_id);

-- Transactional outbox for this service.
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
    CONSTRAINT payment_outbox_status_valid CHECK (status IN ('PENDING', 'DISPATCHING', 'PUBLISHED', 'FAILED', 'DISCARDED'))
);

CREATE INDEX IF NOT EXISTS payment_outbox_dispatch_idx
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

CREATE UNIQUE INDEX IF NOT EXISTS payment_processed_messages_key
    ON processed_messages (consumer, message_id);


CREATE EXTENSION IF NOT EXISTS "pgcrypto";

CREATE TABLE IF NOT EXISTS notifications (
    id                UUID PRIMARY KEY,
    order_id          TEXT NOT NULL,
    channel           TEXT NOT NULL DEFAULT 'EMAIL',
    recipient         TEXT NOT NULL,
    template          TEXT NOT NULL,
    status            TEXT NOT NULL DEFAULT 'QUEUED',
    attempts          INTEGER NOT NULL DEFAULT 0,
    idempotency_key   TEXT,
    event_id          UUID,
    correlation_id    TEXT,
    payload           JSONB NOT NULL DEFAULT '{}'::jsonb,
    error_message     TEXT,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    sent_at           TIMESTAMPTZ,
    CONSTRAINT notifications_status_valid
        CHECK (status IN ('QUEUED', 'SENT', 'FAILED', 'RETRACTED')),
    CONSTRAINT notifications_channel_valid CHECK (channel IN ('EMAIL', 'SMS', 'WEBHOOK')),
    CONSTRAINT notifications_attempts_nonnegative CHECK (attempts >= 0)
);

-- Deduplication: one notification per (order, template, channel). A redelivered
-- event therefore cannot produce a second message.
CREATE UNIQUE INDEX IF NOT EXISTS notifications_dedupe_key
    ON notifications (order_id, template, channel);

CREATE UNIQUE INDEX IF NOT EXISTS notifications_idempotency_key
    ON notifications (idempotency_key) WHERE idempotency_key IS NOT NULL;

CREATE UNIQUE INDEX IF NOT EXISTS notifications_event_key
    ON notifications (event_id) WHERE event_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS notifications_order_idx ON notifications (order_id);
CREATE INDEX IF NOT EXISTS notifications_status_idx ON notifications (status, created_at DESC);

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
    CONSTRAINT notification_outbox_status_valid CHECK (status IN ('PENDING', 'DISPATCHING', 'PUBLISHED', 'FAILED', 'DISCARDED'))
);

CREATE INDEX IF NOT EXISTS notification_outbox_dispatch_idx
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

CREATE UNIQUE INDEX IF NOT EXISTS notification_processed_messages_key
    ON processed_messages (consumer, message_id);

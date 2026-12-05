-- ---------------------------------------------------------------------------
-- Migration 002 — outbox dispatcher lease
--
-- The dispatcher claims rows by taking a lease instead of only reading them, so
-- that two dispatchers (or two orchestrator instances) never publish the same
-- event. Written to be safe on an existing database.
-- ---------------------------------------------------------------------------

ALTER TABLE outbox_events ADD COLUMN IF NOT EXISTS locked_until TIMESTAMPTZ;
ALTER TABLE outbox_events ADD COLUMN IF NOT EXISTS locked_by TEXT;

-- Widen the status check to accept DISPATCHING. The constraint name is derived
-- from the table, so it is looked up dynamically instead of assumed.
DO $$
DECLARE
    constraint_name TEXT;
BEGIN
    FOR constraint_name IN
        SELECT con.conname
        FROM pg_constraint con
        JOIN pg_class rel ON rel.oid = con.conrelid
        WHERE rel.relname = 'outbox_events'
          AND con.contype = 'c'
          AND pg_get_constraintdef(con.oid) LIKE '%status%'
          AND pg_get_constraintdef(con.oid) NOT LIKE '%DISPATCHING%'
    LOOP
        EXECUTE format('ALTER TABLE outbox_events DROP CONSTRAINT %I', constraint_name);
    END LOOP;
END
$$;

ALTER TABLE outbox_events DROP CONSTRAINT IF EXISTS outbox_events_status_lease_valid;
ALTER TABLE outbox_events
    ADD CONSTRAINT outbox_events_status_lease_valid
    CHECK (status IN ('PENDING', 'DISPATCHING', 'PUBLISHED', 'FAILED', 'DISCARDED'));

DROP INDEX IF EXISTS outbox_events_dispatch_idx;

CREATE INDEX IF NOT EXISTS outbox_events_dispatch_lease_idx
    ON outbox_events (status, next_attempt_at) WHERE status IN ('PENDING','DISPATCHING');

-- ---------------------------------------------------------------------------
-- ORBIT — PostgreSQL bootstrap
-- Runs once, on an empty data volume (docker-entrypoint-initdb.d).
--
-- The platform database `orbit` holds orchestration, registry, gateway and
-- audit data. Each demonstrative microservice owns a *separate database*:
-- service boundaries are enforced at the storage layer, not by convention.
-- ---------------------------------------------------------------------------

CREATE DATABASE orbit_payment;
CREATE DATABASE orbit_inventory;
CREATE DATABASE orbit_notification;

\connect orbit
CREATE EXTENSION IF NOT EXISTS "pgcrypto";
CREATE EXTENSION IF NOT EXISTS "pg_trgm";

\connect orbit_payment
CREATE EXTENSION IF NOT EXISTS "pgcrypto";

\connect orbit_inventory
CREATE EXTENSION IF NOT EXISTS "pgcrypto";

\connect orbit_notification
CREATE EXTENSION IF NOT EXISTS "pgcrypto";

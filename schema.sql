-- Floodgate schema
-- Create a .env file to store credentials 
---- DB_NAME= db_name
---- DB_USER= db_user
---- DB_PASSWORD= db_password
---- DB_HOST=localhost
---- DB_PORT=5432
-- Run once against your database before starting the pipeline:
---- psql -d your_db -f schema.sql
CREATE SCHEMA IF NOT EXISTS event_driven;
 
-- All incoming logs
CREATE TABLE IF NOT EXISTS event_driven.logs (
    id                BIGSERIAL   PRIMARY KEY,
    external_id       UUID        NOT NULL,
    event_timestamp   TIMESTAMPTZ NOT NULL,
    level             TEXT        NOT NULL,
    message           TEXT        NOT NULL
);
 
-- Processor checkpoint — tracks how far the processor has read
CREATE TABLE IF NOT EXISTS event_driven.pipeline_state (
    pipeline_name       TEXT        PRIMARY KEY,
    last_processed_id   BIGINT      NOT NULL DEFAULT 0,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
 
INSERT INTO event_driven.pipeline_state (pipeline_name, last_processed_id)
VALUES ('log_reader', 0)
ON CONFLICT (pipeline_name) DO NOTHING;
 
-- ERROR / CRITICAL logs waiting to be alerted
CREATE TABLE IF NOT EXISTS event_driven.notification_queue (
    id          BIGSERIAL   PRIMARY KEY,
    log_id      BIGINT      NOT NULL REFERENCES event_driven.logs(id),
    level       TEXT        NOT NULL,
    message     TEXT        NOT NULL,
    alerted_at  TIMESTAMPTZ DEFAULT NULL,
    UNIQUE (log_id)
);
 
-- Who receives alerts
CREATE TABLE IF NOT EXISTS event_driven.recipients (
    id          SERIAL      PRIMARY KEY,
    name        TEXT        NOT NULL,
    phone       TEXT        NOT NULL UNIQUE,
    active      BOOLEAN     NOT NULL DEFAULT TRUE,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
 
-- One row per recipient per alert event
CREATE TABLE IF NOT EXISTS event_driven.alerts (
    id                      BIGSERIAL   PRIMARY KEY,
    notification_queue_id   BIGINT      NOT NULL REFERENCES event_driven.notification_queue(id),
    recipient_id            INT         NOT NULL REFERENCES event_driven.recipients(id),
    level                   TEXT        NOT NULL,
    message                 TEXT        NOT NULL,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (notification_queue_id, recipient_id)
);
 
-- Indexes
-- Speeds up the processor's constant id > %s ORDER BY id query on a large logs table
CREATE INDEX IF NOT EXISTS idx_logs_level_id
    ON event_driven.logs USING btree (level, id);
 
-- Speeds up the alerter's constant scan for unalerted queue entries
CREATE INDEX IF NOT EXISTS idx_notification_pending
    ON event_driven.notification_queue USING btree (alerted_at, id);
 
-- Sample recipient — update with a real name and number
INSERT INTO event_driven.recipients (name, phone)
VALUES ('Admin', '+15550000001')
ON CONFLICT (phone) DO NOTHING;
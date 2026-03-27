LOG PIPELINE MONITOR
====================

A real-time log ingestion, processing, and alerting pipeline built with
Python and PostgreSQL. Handles anywhere from 1 to 10,000+ logs/sec using
adaptive batch sizing.


HOW IT WORKS
------------

Logs are inserted into event_driven.logs by the generator. The processor
reads them in order, filters ERROR and CRITICAL entries into
notification_queue, and advances a checkpoint so nothing is processed
twice. The alerter picks up the queue and writes one alert row per active
recipient into the alerts table. All three run concurrently and scale
their batch sizes up during bursts and back down when idle.


SETUP
-----

Install dependencies:

    pip install psycopg2-binary python-dotenv fastapi uvicorn

Create a .env file in the project root:

    DB_NAME=your_db
    DB_USER=your_user
    DB_PASSWORD=your_password
    DB_HOST=localhost
    DB_PORT=5432

Create tables:

  CREATE TABLE event_driven.alerts (
	id serial4 NOT NULL,
	notification_queue_id int4 NOT NULL,
	recipient_id int4 NOT NULL,
	"level" text NOT NULL,
	message text NOT NULL,
	created_at timestamptz DEFAULT now() NOT NULL,
	CONSTRAINT alerts_notification_queue_id_recipient_id_key UNIQUE (notification_queue_id, recipient_id),
	CONSTRAINT alerts_pkey PRIMARY KEY (id)
);

ALTER TABLE event_driven.alerts ADD CONSTRAINT alerts_notification_queue_id_fkey FOREIGN KEY (notification_queue_id) REFERENCES event_driven.notification_queue(id);
ALTER TABLE event_driven.alerts ADD CONSTRAINT alerts_recipient_id_fkey FOREIGN KEY (recipient_id) REFERENCES event_driven.recipients(id);

CREATE TABLE event_driven.logs (
	id bigserial NOT NULL,
	external_id text NOT NULL,
	event_timestamp timestamptz NOT NULL,
	"level" text NOT NULL,
	message text NOT NULL,
	created_at timestamptz DEFAULT now() NOT NULL,
	CONSTRAINT logs_external_id_key UNIQUE (external_id),
	CONSTRAINT logs_level_check CHECK ((level = ANY (ARRAY['DEBUG'::text, 'INFO'::text, 'WARNING'::text, 'ERROR'::text, 'CRITICAL'::text]))),
	CONSTRAINT logs_pkey PRIMARY KEY (id)
);
CREATE INDEX idx_logs_level_id ON event_driven.logs USING btree (level, id);

CREATE TABLE event_driven.notification_queue (
	id bigserial NOT NULL,
	log_id int8 NOT NULL,
	"level" text NOT NULL,
	message text NOT NULL,
	status text DEFAULT 'PENDING'::text NOT NULL,
	created_at timestamptz DEFAULT now() NULL,
	alerted_at timestamptz NULL,
	CONSTRAINT notification_queue_pkey PRIMARY KEY (id),
	CONSTRAINT unique_log_alert UNIQUE (log_id)
);
CREATE INDEX idx_notification_pending ON event_driven.notification_queue USING btree (status, id);

ALTER TABLE event_driven.notification_queue ADD CONSTRAINT notification_queue_log_id_fkey FOREIGN KEY (log_id) REFERENCES event_driven.logs(id);

CREATE TABLE event_driven.pipeline_state (
	pipeline_name text NOT NULL,
	last_processed_id int8 NOT NULL,
	updated_at timestamptz DEFAULT now() NULL,
	CONSTRAINT pipeline_state_pkey PRIMARY KEY (pipeline_name)
);

CREATE TABLE event_driven.recipients (
	id serial4 NOT NULL,
	"name" text NOT NULL,
	phone text NOT NULL,
	active bool DEFAULT true NOT NULL,
	created_at timestamptz DEFAULT now() NOT NULL,
	CONSTRAINT recipients_phone_key UNIQUE (phone),
	CONSTRAINT recipients_pkey PRIMARY KEY (id)
);


RUNNING THE LIVE PIPELINE
--------------------------

Open four terminals and run one script in each:

    python log_generator.py
    python log_processor.py
    python log_alerter.py
    python dashboard.py

Then open http://localhost:8000 to view the dashboard.


RUNNING THE TEST SCRIPT
------------------------

test_workflow.py runs all three stages concurrently in a single process.
Rows are tagged with a unique run ID and cleaned up automatically.

    python test_workflow.py                  30-second run, cleans up after
    python test_workflow.py --duration 60    longer run
    python test_workflow.py --keep           leave rows in DB for inspection


FRESH START
-----------

Run these two SQL commands to clear all data and reset the checkpoint:

    TRUNCATE TABLE event_driven.logs RESTART IDENTITY CASCADE;

    UPDATE event_driven.pipeline_state
    SET last_processed_id = 0, updated_at = NOW()
    WHERE pipeline_name = 'log_reader';

Then restart your scripts.


DASHBOARD
---------

Polls every 2 seconds and shows total logs, error count, notification
queue status, processor lag, a per-level breakdown, and a 60-second
volume sparkline.
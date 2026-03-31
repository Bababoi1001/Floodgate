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

    pip install -r requirements.txt

Create a .env file in the project root:

    DB_NAME=your_db
    DB_USER=your_user
    DB_PASSWORD=your_password
    DB_HOST=localhost
    DB_PORT=5432

Create the schema using schema.sql

RUNNING THE LIVE PIPELINE
--------------------------

Open four terminals and run one script in each:

    python test_workflow.py [ add a "--duration" at the end for it to automatically end execution after the set time ]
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
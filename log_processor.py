import psycopg2
import psycopg2.extras
import time
import signal
from dotenv import load_dotenv
import os

load_dotenv()

DB_CONFIG = {
    "dbname":   os.getenv("DB_NAME"),
    "user":     os.getenv("DB_USER"),
    "password": os.getenv("DB_PASSWORD"),
    "host":     os.getenv("DB_HOST"),
    "port":     int(os.getenv("DB_PORT", 5432)),
}

PIPELINE_NAME = "log_reader"

# ── Adaptive batch sizing ──────────────────────────────────────────────────────
# Batch size grows when the queue is deep (catching up after a burst) and
# shrinks back down when things are quiet (1 log/sec trickle).
BATCH_MIN      = 50      # minimum rows per cycle — keeps latency low at idle
BATCH_MAX      = 5000    # maximum rows per cycle — safe upper bound for memory
BATCH_SCALE    = 2.0     # multiply batch size when full batch returned (busy)
BATCH_SHRINK   = 0.5     # multiply batch size when partial batch returned (quiet)

# ── Adaptive sleep ─────────────────────────────────────────────────────────────
# Sleep only when there is nothing to do, and back off progressively so we
# don't hammer Postgres with empty polls. Reset immediately when work arrives.
SLEEP_MIN      = 0.05    # seconds — first idle pause (50 ms)
SLEEP_MAX      = 2.0     # seconds — longest we'll wait before checking again
SLEEP_BACKOFF  = 2.0     # multiply sleep duration each consecutive idle cycle

running = True


def shutdown_handler(signum, frame):
    global running
    print("Shutting down gracefully...")
    running = False


signal.signal(signal.SIGINT,  shutdown_handler)
signal.signal(signal.SIGTERM, shutdown_handler)


def initialize_checkpoint(cur):
    cur.execute("""
        INSERT INTO event_driven.pipeline_state (pipeline_name, last_processed_id, updated_at)
        VALUES (
            %s,
            COALESCE((SELECT MAX(id) FROM event_driven.logs), 0),
            NOW()
        )
        ON CONFLICT (pipeline_name) DO NOTHING
    """, (PIPELINE_NAME,))


def get_checkpoint(cur):
    cur.execute("""
        SELECT last_processed_id
        FROM event_driven.pipeline_state
        WHERE pipeline_name = %s
    """, (PIPELINE_NAME,))
    return cur.fetchone()[0]


def update_checkpoint(cur, last_id):
    cur.execute("""
        UPDATE event_driven.pipeline_state
        SET last_processed_id = %s,
            updated_at = NOW()
        WHERE pipeline_name = %s
    """, (last_id, PIPELINE_NAME))


def process_batch(cur, last_processed_id, batch_size):
    """
    Fetch up to batch_size logs > last_processed_id.
    Bulk-insert ERROR/CRITICAL entries into notification_queue.
    Returns (max_id_processed, rows_fetched).
    """
    cur.execute("""
        SELECT id, level, message
        FROM event_driven.logs
        WHERE id > %s
        ORDER BY id
        LIMIT %s
    """, (last_processed_id, batch_size))

    rows = cur.fetchall()
    if not rows:
        return None, 0

    error_rows = [
        (log_id, level, message)
        for log_id, level, message in rows
        if level in ("ERROR", "CRITICAL")
    ]

    if error_rows:
        psycopg2.extras.execute_values(cur, """
            INSERT INTO event_driven.notification_queue (log_id, level, message)
            VALUES %s
            ON CONFLICT (log_id) DO NOTHING
        """, error_rows)

    max_id = rows[-1][0]
    return max_id, len(rows)


def main():
    global running

    conn = psycopg2.connect(**DB_CONFIG)
    conn.autocommit = False
    cur = conn.cursor()

    print("Starting log processor (adaptive)...")
    print(f"  Batch: {BATCH_MIN}–{BATCH_MAX} rows  |  Sleep: {SLEEP_MIN}–{SLEEP_MAX}s")

    initialize_checkpoint(cur)
    conn.commit()

    batch_size  = BATCH_MIN
    sleep_time  = SLEEP_MIN
    idle_cycles = 0

    while running:
        try:
            last_id = get_checkpoint(cur)
            new_last_id, fetched = process_batch(cur, last_id, batch_size)

            if new_last_id is not None:
                update_checkpoint(cur, new_last_id)
                conn.commit()

                # Busy: full batch returned → scale up, reset sleep
                if fetched == batch_size:
                    batch_size  = min(int(batch_size * BATCH_SCALE), BATCH_MAX)
                    sleep_time  = SLEEP_MIN
                    idle_cycles = 0
                    print(f"  [busy]  processed {fetched:,} rows up to id={new_last_id}  batch_size→{batch_size:,}")

                # Partial: some work but queue nearly drained → shrink back
                else:
                    batch_size  = max(int(batch_size * BATCH_SHRINK), BATCH_MIN)
                    sleep_time  = SLEEP_MIN
                    idle_cycles = 0
                    print(f"  [drain] processed {fetched:,} rows up to id={new_last_id}  batch_size→{batch_size:,}")

            else:
                conn.commit()
                # Idle: nothing in queue → back off sleep progressively
                idle_cycles += 1
                sleep_time   = min(sleep_time * SLEEP_BACKOFF, SLEEP_MAX)
                if idle_cycles <= 3 or idle_cycles % 10 == 0:
                    print(f"  [idle]  no new logs  sleep={sleep_time:.2f}s  cycles={idle_cycles}")
                time.sleep(sleep_time)

        except Exception as e:
            conn.rollback()
            print(f"  [error] {e}")
            time.sleep(1)

    cur.close()
    conn.close()
    print("Processor stopped.")


if __name__ == "__main__":
    main()
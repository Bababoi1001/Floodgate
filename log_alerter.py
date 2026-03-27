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

# ── Adaptive batch sizing ──────────────────────────────────────────────────────
BATCH_MIN      = 50
BATCH_MAX      = 2000    # smaller than processor — fan-out multiplies row count
BATCH_SCALE    = 2.0
BATCH_SHRINK   = 0.5

# ── Adaptive sleep ─────────────────────────────────────────────────────────────
SLEEP_MIN      = 0.05
SLEEP_MAX      = 2.0
SLEEP_BACKOFF  = 2.0

running = True


def shutdown_handler(signum, frame):
    global running
    print("Shutting down gracefully...")
    running = False


signal.signal(signal.SIGINT,  shutdown_handler)
signal.signal(signal.SIGTERM, shutdown_handler)


def get_active_recipients(cur):
    cur.execute("""
        SELECT id, name FROM event_driven.recipients WHERE active = TRUE
    """)
    return cur.fetchall()


def process_batch(cur, batch_size):
    """
    Fetch up to batch_size unalerted queue entries.
    Fan out one alert row per active recipient.
    Stamp alerted_at on processed queue entries.
    Returns number of queue entries processed.
    """
    cur.execute("""
        SELECT id, level, message
        FROM event_driven.notification_queue
        WHERE alerted_at IS NULL
        ORDER BY id
        LIMIT %s
        FOR UPDATE SKIP LOCKED
    """, (batch_size,))

    rows = cur.fetchall()
    if not rows:
        return 0

    recipients = get_active_recipients(cur)
    if not recipients:
        return 0

    alert_rows = [
        (queue_id, rec_id, level, message)
        for queue_id, level, message in rows
        for rec_id, _name in recipients
    ]

    psycopg2.extras.execute_values(cur, """
        INSERT INTO event_driven.alerts
            (notification_queue_id, recipient_id, level, message)
        VALUES %s
        ON CONFLICT (notification_queue_id, recipient_id) DO NOTHING
    """, alert_rows)

    queue_ids = [r[0] for r in rows]
    cur.execute("""
        UPDATE event_driven.notification_queue
        SET alerted_at = NOW()
        WHERE id = ANY(%s)
    """, (queue_ids,))

    return len(rows)


def main():
    global running

    conn = psycopg2.connect(**DB_CONFIG)
    conn.autocommit = False
    cur = conn.cursor()

    print("Starting log alerter (adaptive)...")
    print(f"  Batch: {BATCH_MIN}–{BATCH_MAX} rows  |  Sleep: {SLEEP_MIN}–{SLEEP_MAX}s")

    batch_size  = BATCH_MIN
    sleep_time  = SLEEP_MIN
    idle_cycles = 0

    while running:
        try:
            processed = process_batch(cur, batch_size)
            conn.commit()

            if processed > 0:
                if processed == batch_size:
                    batch_size  = min(int(batch_size * BATCH_SCALE), BATCH_MAX)
                    sleep_time  = SLEEP_MIN
                    idle_cycles = 0
                    print(f"  [busy]  alerted {processed:,} entries  batch_size→{batch_size:,}")
                else:
                    batch_size  = max(int(batch_size * BATCH_SHRINK), BATCH_MIN)
                    sleep_time  = SLEEP_MIN
                    idle_cycles = 0
                    print(f"  [drain] alerted {processed:,} entries  batch_size→{batch_size:,}")

            else:
                idle_cycles += 1
                sleep_time   = min(sleep_time * SLEEP_BACKOFF, SLEEP_MAX)
                if idle_cycles <= 3 or idle_cycles % 10 == 0:
                    print(f"  [idle]  queue empty  sleep={sleep_time:.2f}s  cycles={idle_cycles}")
                time.sleep(sleep_time)

        except Exception as e:
            conn.rollback()
            print(f"  [error] {e}")
            time.sleep(1)

    cur.close()
    conn.close()
    print("Alerter stopped.")


if __name__ == "__main__":
    main()
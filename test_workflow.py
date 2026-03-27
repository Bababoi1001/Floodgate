"""
test_workflow.py

Runs generator, processor, and alerter concurrently in threads —
exactly mirroring the real pipeline. The dashboard will show live
lag, queue drain, and alert fan-out in real time.

Usage:
  python test_workflow.py                  # 30s run, then cleanup
  python test_workflow.py --duration 60    # 60s run
  python test_workflow.py --keep           # skip cleanup, inspect rows in DB
"""

import argparse
import uuid
import random
import time
import threading
import psycopg2
import psycopg2.extras
from datetime import datetime, timezone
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

# ── Rate config ────────────────────────────────────────────────────────────────
SUSTAINED_RATE    = 500
BURST_RATE        = 2000
BURST_DURATION    = 5
BURST_INTERVAL    = 20
ERROR_PROBABILITY = 0.05

LEVELS_NORMAL = ["DEBUG", "INFO", "WARNING"]
LEVELS_ERROR  = ["ERROR", "CRITICAL"]

# ── Adaptive processor / alerter config ───────────────────────────────────────
BATCH_MIN     = 50
PROC_BATCH_MAX  = 5000
ALERT_BATCH_MAX = 2000
BATCH_SCALE   = 2.0
BATCH_SHRINK  = 0.5
SLEEP_MIN     = 0.05
SLEEP_MAX     = 2.0
SLEEP_BACKOFF = 2.0

PIPELINE_NAME = "log_reader"
SEP = "─" * 60


# ── Shared stop event ──────────────────────────────────────────────────────────
stop_event = threading.Event()


# ── Stats (for final summary) ──────────────────────────────────────────────────
stats = {
    "inserted":   0,
    "bursts":     0,
    "lock":       threading.Lock(),
}


def get_conn():
    conn = psycopg2.connect(**DB_CONFIG)
    conn.autocommit = False
    return conn


def generate_batch(run_id, size):
    rows = []
    for _ in range(size):
        level = (random.choice(LEVELS_ERROR)
                 if random.random() < ERROR_PROBABILITY
                 else random.choice(LEVELS_NORMAL))
        rows.append((
            str(uuid.uuid4()),
            datetime.now(timezone.utc),
            level,
            f"[test:{run_id}] Log message with level {level}",
        ))
    return rows


# ── Thread 1: Generator ────────────────────────────────────────────────────────

def run_generator(run_id, duration_sec):
    conn = get_conn()
    cur  = conn.cursor()

    print(f"  [generator] started — sustained={SUSTAINED_RATE}/s  burst={BURST_RATE}/s")

    start      = time.time()
    last_burst = start

    try:
        while not stop_event.is_set() and (time.time() - start) < duration_sec:
            now = time.time()

            if (now - last_burst) >= BURST_INTERVAL:
                with stats["lock"]:
                    stats["bursts"] += 1
                burst_num = stats["bursts"]
                print(f"\n  [generator] ⚡ BURST #{burst_num} START")
                burst_end = now + BURST_DURATION

                while time.time() < burst_end and not stop_event.is_set():
                    batch = generate_batch(run_id, BURST_RATE)
                    psycopg2.extras.execute_values(cur, """
                        INSERT INTO event_driven.logs
                            (external_id, event_timestamp, level, message)
                        VALUES %s
                    """, batch)
                    conn.commit()
                    with stats["lock"]:
                        stats["inserted"] += len(batch)
                    time.sleep(1)

                last_burst = time.time()
                print(f"  [generator] ⚡ BURST #{burst_num} END")

            else:
                batch = generate_batch(run_id, SUSTAINED_RATE)
                psycopg2.extras.execute_values(cur, """
                    INSERT INTO event_driven.logs
                        (external_id, event_timestamp, level, message)
                    VALUES %s
                """, batch)
                conn.commit()
                with stats["lock"]:
                    stats["inserted"] += len(batch)
                time.sleep(1)

    except Exception as e:
        print(f"  [generator] error: {e}")
    finally:
        cur.close()
        conn.close()
        print("  [generator] stopped")


# ── Thread 2: Processor ────────────────────────────────────────────────────────

def run_processor(run_id):
    conn = get_conn()
    cur  = conn.cursor()

    # Initialize checkpoint to current max so we only process test logs
    cur.execute("""
        INSERT INTO event_driven.pipeline_state (pipeline_name, last_processed_id, updated_at)
        VALUES (%s, COALESCE((SELECT MAX(id) FROM event_driven.logs), 0), NOW())
        ON CONFLICT (pipeline_name) DO UPDATE
            SET last_processed_id = COALESCE((SELECT MAX(id) FROM event_driven.logs), 0),
                updated_at = NOW()
    """, (PIPELINE_NAME,))
    conn.commit()

    print("  [processor] started (adaptive)")

    batch_size  = BATCH_MIN
    sleep_time  = SLEEP_MIN
    idle_cycles = 0

    try:
        while not stop_event.is_set():
            cur.execute("""
                SELECT last_processed_id FROM event_driven.pipeline_state
                WHERE pipeline_name = %s
            """, (PIPELINE_NAME,))
            last_id = cur.fetchone()[0]

            cur.execute("""
                SELECT id, level, message
                FROM event_driven.logs
                WHERE id > %s AND message LIKE %s
                ORDER BY id
                LIMIT %s
            """, (last_id, f"[test:{run_id}]%", batch_size))
            rows = cur.fetchall()

            if rows:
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
                cur.execute("""
                    UPDATE event_driven.pipeline_state
                    SET last_processed_id = %s, updated_at = NOW()
                    WHERE pipeline_name = %s
                """, (max_id, PIPELINE_NAME))
                conn.commit()

                fetched = len(rows)
                if fetched == batch_size:
                    batch_size  = min(int(batch_size * BATCH_SCALE), PROC_BATCH_MAX)
                    sleep_time  = SLEEP_MIN
                    idle_cycles = 0
                    print(f"  [processor] busy   {fetched:>6,} rows  batch→{batch_size:,}")
                else:
                    batch_size  = max(int(batch_size * BATCH_SHRINK), BATCH_MIN)
                    sleep_time  = SLEEP_MIN
                    idle_cycles = 0
                    print(f"  [processor] drain  {fetched:>6,} rows  batch→{batch_size:,}")
            else:
                conn.commit()
                idle_cycles += 1
                sleep_time   = min(sleep_time * SLEEP_BACKOFF, SLEEP_MAX)
                if idle_cycles <= 3 or idle_cycles % 20 == 0:
                    print(f"  [processor] idle   sleep={sleep_time:.2f}s")
                time.sleep(sleep_time)

    except Exception as e:
        print(f"  [processor] error: {e}")
    finally:
        cur.close()
        conn.close()
        print("  [processor] stopped")


# ── Thread 3: Alerter ──────────────────────────────────────────────────────────

def run_alerter(run_id):
    conn = get_conn()
    cur  = conn.cursor()

    print("  [alerter]   started (adaptive)")

    batch_size  = BATCH_MIN
    sleep_time  = SLEEP_MIN
    idle_cycles = 0

    try:
        while not stop_event.is_set():
            cur.execute("""
                SELECT id, name FROM event_driven.recipients WHERE active = TRUE
            """)
            recipients = cur.fetchall()

            cur.execute("""
                SELECT nq.id, nq.level, nq.message
                FROM event_driven.notification_queue nq
                JOIN event_driven.logs l ON l.id = nq.log_id
                WHERE nq.alerted_at IS NULL
                  AND l.message LIKE %s
                ORDER BY nq.id
                LIMIT %s
                FOR UPDATE OF nq SKIP LOCKED
            """, (f"[test:{run_id}]%", batch_size))
            rows = cur.fetchall()

            if rows and recipients:
                alert_rows = [
                    (queue_id, rec_id, level, message)
                    for queue_id, level, message in rows
                    for rec_id, _ in recipients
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
                conn.commit()

                processed = len(rows)
                if processed == batch_size:
                    batch_size  = min(int(batch_size * BATCH_SCALE), ALERT_BATCH_MAX)
                    sleep_time  = SLEEP_MIN
                    idle_cycles = 0
                    print(f"  [alerter]   busy   {processed:>6,} entries  batch→{batch_size:,}")
                else:
                    batch_size  = max(int(batch_size * BATCH_SHRINK), BATCH_MIN)
                    sleep_time  = SLEEP_MIN
                    idle_cycles = 0
                    print(f"  [alerter]   drain  {processed:>6,} entries  batch→{batch_size:,}")
            else:
                conn.commit()
                idle_cycles += 1
                sleep_time   = min(sleep_time * SLEEP_BACKOFF, SLEEP_MAX)
                if idle_cycles <= 3 or idle_cycles % 20 == 0:
                    print(f"  [alerter]   idle   sleep={sleep_time:.2f}s")
                time.sleep(sleep_time)

    except Exception as e:
        print(f"  [alerter] error: {e}")
    finally:
        cur.close()
        conn.close()
        print("  [alerter]   stopped")


# ── Summary ────────────────────────────────────────────────────────────────────

def print_summary(run_id):
    conn = get_conn()
    cur  = conn.cursor()

    print(f"\n{SEP}\n  SUMMARY\n{SEP}")

    cur.execute("SELECT COUNT(*), level FROM event_driven.logs WHERE message LIKE %s GROUP BY level ORDER BY level", (f"[test:{run_id}]%",))
    level_rows = cur.fetchall()
    total = sum(c for c, _ in level_rows)

    print(f"\n  {'Metric':<40} {'Value':>10}")
    print(f"  {'─'*40} {'─'*10}")
    print(f"  {'Logs inserted':<40} {total:>10,}")
    for count, level in level_rows:
        print(f"    {'└─ ' + level:<38} {count:>10,}")

    cur.execute("""
        SELECT
            COUNT(*)                                        AS total,
            COUNT(*) FILTER (WHERE alerted_at IS NOT NULL) AS alerted,
            COUNT(*) FILTER (WHERE alerted_at IS NULL)      AS pending
        FROM event_driven.notification_queue nq
        JOIN event_driven.logs l ON l.id = nq.log_id
        WHERE l.message LIKE %s
    """, (f"[test:{run_id}]%",))
    q = cur.fetchone()
    print(f"  {'Queued (ERROR/CRITICAL)':<40} {q[0]:>10,}")
    print(f"  {'  └─ Alerted':<40} {q[1]:>10,}")
    print(f"  {'  └─ Pending (not yet alerted)':<40} {q[2]:>10,}")

    cur.execute("""
        SELECT COUNT(*) FROM event_driven.alerts a
        JOIN event_driven.notification_queue nq ON nq.id = a.notification_queue_id
        JOIN event_driven.logs l ON l.id = nq.log_id
        WHERE l.message LIKE %s
    """, (f"[test:{run_id}]%",))
    alerts = cur.fetchone()[0]
    print(f"  {'Alert rows written':<40} {alerts:>10,}")
    print(f"  {'Bursts fired':<40} {stats['bursts']:>10,}")

    cur.close()
    conn.close()


# ── Cleanup ────────────────────────────────────────────────────────────────────

def cleanup(run_id):
    print(f"\n{SEP}\n  CLEANUP\n{SEP}")
    conn = get_conn()
    cur  = conn.cursor()

    cur.execute("""
        DELETE FROM event_driven.alerts
        WHERE notification_queue_id IN (
            SELECT nq.id FROM event_driven.notification_queue nq
            JOIN event_driven.logs l ON l.id = nq.log_id
            WHERE l.message LIKE %s
        )
    """, (f"[test:{run_id}]%",))
    print(f"  ✓  Deleted {cur.rowcount:,} alert row(s)")

    cur.execute("""
        DELETE FROM event_driven.notification_queue
        WHERE log_id IN (SELECT id FROM event_driven.logs WHERE message LIKE %s)
    """, (f"[test:{run_id}]%",))
    print(f"  ✓  Deleted {cur.rowcount:,} notification_queue row(s)")

    cur.execute("DELETE FROM event_driven.logs WHERE message LIKE %s", (f"[test:{run_id}]%",))
    print(f"  ✓  Deleted {cur.rowcount:,} log row(s)")

    conn.commit()
    cur.close()
    conn.close()


# ── Main ───────────────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(description="Concurrent pipeline test")
    parser.add_argument("--duration", type=int, default=30,
                        help="How long to generate logs in seconds (default: 30)")
    parser.add_argument("--keep", action="store_true",
                        help="Skip cleanup so you can inspect rows in the DB")
    args = parser.parse_args()

    run_id = str(uuid.uuid4())[:8]

    print(f"\n{'═' * 60}")
    print(f"  Concurrent Pipeline Test  |  run_id={run_id}")
    print(f"  Sustained: {SUSTAINED_RATE:,}/s  |  Burst: {BURST_RATE:,}/s  |  Duration: {args.duration}s")
    print(f"  All three stages run simultaneously — open the dashboard to watch live")
    print(f"{'═' * 60}\n")

    # Spin up all three threads
    threads = [
        threading.Thread(target=run_generator, args=(run_id, args.duration), name="generator", daemon=True),
        threading.Thread(target=run_processor, args=(run_id,),               name="processor", daemon=True),
        threading.Thread(target=run_alerter,   args=(run_id,),               name="alerter",   daemon=True),
    ]

    for t in threads:
        t.start()

    # Wait for generator to finish, then signal processor/alerter to stop
    threads[0].join()
    print(f"\n  Generator done — letting processor & alerter drain...")

    # Give processor and alerter time to fully drain the queue
    drain_start = time.time()
    while True:
        conn = get_conn()
        cur  = conn.cursor()
        cur.execute("""
            SELECT COUNT(*) FROM event_driven.notification_queue nq
            JOIN event_driven.logs l ON l.id = nq.log_id
            WHERE nq.alerted_at IS NULL AND l.message LIKE %s
        """, (f"[test:{run_id}]%",))
        pending = cur.fetchone()[0]

        cur.execute("""
            SELECT MAX(l.id) - COALESCE(
                (SELECT last_processed_id FROM event_driven.pipeline_state
                 WHERE pipeline_name = %s), 0)
            FROM event_driven.logs l
            WHERE l.message LIKE %s
        """, (PIPELINE_NAME, f"[test:{run_id}]%"))
        lag = cur.fetchone()[0] or 0
        cur.close()
        conn.close()

        elapsed = time.time() - drain_start
        print(f"  Draining... lag={lag:,}  pending_alerts={pending:,}  ({elapsed:.0f}s)")

        if lag == 0 and pending == 0:
            print("  ✓ Fully drained")
            break

        if elapsed > 120:
            print("  ⚠ Drain timeout after 120s — stopping anyway")
            break

        time.sleep(2)

    stop_event.set()
    for t in threads[1:]:
        t.join(timeout=5)

    print_summary(run_id)

    if args.keep:
        print(f"\n  Skipping cleanup (--keep).  Filter with:  message LIKE '[test:{run_id}]%'")
    else:
        cleanup(run_id)

    print(f"\n{'═' * 60}  Done.\n")


if __name__ == "__main__":
    main()
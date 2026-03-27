import psycopg2
import uuid
import random
import time
from datetime import datetime, timezone
from dotenv import load_dotenv
import os

load_dotenv()

DB_CONFIG = {
    "dbname": os.getenv("DB_NAME"),
    "user": os.getenv("DB_USER"),
    "password": os.getenv("DB_PASSWORD"),
    "host": os.getenv("DB_HOST"),
    "port": int(os.getenv("DB_PORT", 5432)),
}

SUSTAINED_RATE = 200          # logs per second
BURST_RATE = 1000             # logs per second
BURST_DURATION = 5            # seconds
BURST_INTERVAL = 20           # seconds between bursts
ERROR_PROBABILITY = 0.05      # 5% logs are ERROR or CRITICAL

levels_normal = ["DEBUG", "INFO", "WARNING"]
levels_error = ["ERROR", "CRITICAL"]

def generate_log():
    if random.random() < ERROR_PROBABILITY:
        level = random.choice(levels_error)
    else:
        level = random.choice(levels_normal)

    return (
        str(uuid.uuid4()),
        datetime.now(timezone.utc),
        level,
        f"Log message with level {level}"
    )


def insert_batch(cur, batch):
    cur.executemany("""
        INSERT INTO event_driven.logs (external_id, event_timestamp, level, message)
        VALUES (%s, %s, %s, %s)
    """, batch)


def main():
    conn = psycopg2.connect(**DB_CONFIG)
    conn.autocommit = False
    cur = conn.cursor()

    print("Starting log generator...")

    start_time = time.time()
    last_burst = start_time

    try:
        while True:
            now = time.time()

            # Determine if we are in burst mode
            if now - last_burst >= BURST_INTERVAL:
                print("BURST MODE START")
                burst_end = now + BURST_DURATION

                while time.time() < burst_end:
                    batch = [generate_log() for _ in range(BURST_RATE)]
                    insert_batch(cur, batch)
                    conn.commit()
                    time.sleep(1)

                last_burst = time.time()
                print("BURST MODE END")

            else:
                batch = [generate_log() for _ in range(SUSTAINED_RATE)]
                insert_batch(cur, batch)
                conn.commit()
                time.sleep(1)

    except KeyboardInterrupt:
        print("Stopping generator...")
    finally:
        cur.close()
        conn.close()


if __name__ == "__main__":
    main()
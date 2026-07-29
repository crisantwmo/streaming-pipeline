"""
Consumes clickstream events and computes real-time metrics using
10-second tumbling windows: event counts per page and per event_type.

This is a lightweight, dependency-free stand-in for a Spark/Flink
streaming job -- same windowing concept, easier to run locally.
Results are printed to the console and appended to a CSV for later
analysis (e.g. loading into Postgres or a BI tool).
"""
import csv
import json
import os
from collections import Counter, defaultdict
from datetime import datetime, timezone

from kafka import KafkaConsumer

TOPIC = "clickstream_events"
BOOTSTRAP_SERVERS = ["localhost:19092"]
WINDOW_SECONDS = 10
OUTPUT_CSV = "window_metrics.csv"

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    auto_offset_reset="latest",
    consumer_timeout_ms=1000,  # lets us check the window on a timer even if idle
)


def ensure_csv_header():
    if not os.path.exists(OUTPUT_CSV):
        with open(OUTPUT_CSV, "w", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(["window_end_utc", "page", "event_type", "event_count"])


def flush_window(window_start, counts: Counter):
    if not counts:
        return
    window_end = datetime.now(timezone.utc).isoformat()
    with open(OUTPUT_CSV, "a", newline="") as f:
        writer = csv.writer(f)
        for (page, event_type), count in counts.items():
            writer.writerow([window_end, page, event_type, count])

    print(f"\n--- window closed @ {window_end} ({WINDOW_SECONDS}s tumbling window) ---")
    for (page, event_type), count in sorted(counts.items(), key=lambda x: -x[1]):
        print(f"  {page:<20} {event_type:<15} {count}")
    print("-" * 60)


def main():
    ensure_csv_header()
    print(f"Consuming from '{TOPIC}', aggregating in {WINDOW_SECONDS}s windows...")
    print("Run producer.py in another terminal to generate events.\n")

    window_start = datetime.now(timezone.utc)
    counts = Counter()

    try:
        while True:
            for message in consumer:
                event = message.value
                counts[(event["page"], event["event_type"])] += 1

                elapsed = (datetime.now(timezone.utc) - window_start).total_seconds()
                if elapsed >= WINDOW_SECONDS:
                    flush_window(window_start, counts)
                    counts = Counter()
                    window_start = datetime.now(timezone.utc)

            # consumer_timeout_ms triggers this even with no new messages,
            # so idle windows still get closed on schedule.
            elapsed = (datetime.now(timezone.utc) - window_start).total_seconds()
            if elapsed >= WINDOW_SECONDS:
                flush_window(window_start, counts)
                counts = Counter()
                window_start = datetime.now(timezone.utc)
    except KeyboardInterrupt:
        print("\nStopping consumer.")


if __name__ == "__main__":
    main()

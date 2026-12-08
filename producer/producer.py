"""
Kafka Event Producer for Real-time E-commerce Sales Analytics.

Purpose: Reads e-commerce event rows from a CSV file in chunks and publishes
         each row as a JSON message to a Kafka topic, keyed by user_session.
Inputs:  CSV file (--csv), Kafka bootstrap & topic from .env or CLI args.
Outputs: JSON messages published to Kafka topic (default: raw-events).
"""

import argparse
import json
import os
import signal
import sys
import time
from typing import Optional

import pandas as pd
from dotenv import load_dotenv
from kafka import KafkaProducer

# Flag for clean shutdown on Ctrl+C (SIGINT)
_stop_requested = False


def _handle_sigint(signum, frame):
    global _stop_requested
    _stop_requested = True
    print("\n[producer] Ctrl+C received, finishing current batch and flushing...")


def parse_args() -> argparse.Namespace:
    load_dotenv()
    parser = argparse.ArgumentParser(description="Publish e-commerce CSV events to Kafka.")
    parser.add_argument(
        "--csv",
        default=os.getenv("CSV_PATH", "data/sample_20k.csv"),
        help="Path to input CSV file (default: CSV_PATH from .env or data/sample_20k.csv)",
    )
    parser.add_argument(
        "--max-rows",
        type=int,
        default=100000,
        help="Maximum rows to publish; 0 = all rows (default: 100000)",
    )
    parser.add_argument(
        "--rate",
        type=float,
        default=500.0,
        help="Target publish rate in messages/sec (default: 500)",
    )
    parser.add_argument(
        "--topic",
        default=os.getenv("TOPIC_RAW", "raw-events"),
        help="Target Kafka topic (default: TOPIC_RAW from .env or raw-events)",
    )
    parser.add_argument(
        "--speedup",
        type=float,
        default=0.0,
        help="Optional: pace by event_time deltas divided by speedup factor (overrides --rate)",
    )
    return parser.parse_args()


def clean_row(row_dict: dict) -> dict:
    """Convert pandas NaN/NaT values to None so json.dumps emits JSON null."""
    cleaned = {}
    for k, v in row_dict.items():
        if pd.isna(v):
            cleaned[k] = None
        else:
            cleaned[k] = v
    return cleaned


def main() -> int:
    signal.signal(signal.SIGINT, _handle_sigint)
    args = parse_args()
    bootstrap = os.getenv("KAFKA_BOOTSTRAP", "127.0.0.1:9092").replace("localhost:", "127.0.0.1:")

    if not os.path.exists(args.csv):
        print(f"[error] CSV file not found: {args.csv}", file=sys.stderr)
        return 1

    # Key by user_session so all events for a session land on the same partition in order.
    # acks='all' ensures durability before moving on.
    producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        key_serializer=lambda k: k.encode("utf-8") if k is not None else None,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
    )

    sent = 0
    batch_count = 0
    batch_size = 100
    prev_event_ts: Optional[pd.Timestamp] = None
    start_time = time.time()

    try:
        for chunk in pd.read_csv(args.csv, chunksize=10000):
            for row in chunk.to_dict(orient="records"):
                if _stop_requested:
                    break
                if args.max_rows > 0 and sent >= args.max_rows:
                    break

                event = clean_row(row)
                session_key = str(event.get("user_session") or "")

                # Optional event-time pacing
                if args.speedup > 0 and event.get("event_time"):
                    cur_ts = pd.to_datetime(event["event_time"], utc=True, errors="coerce")
                    if prev_event_ts is not None and pd.notna(cur_ts):
                        delta = (cur_ts - prev_event_ts).total_seconds()
                        if delta > 0:
                            time.sleep(min(delta / args.speedup, 2.0))
                    if pd.notna(cur_ts):
                        prev_event_ts = cur_ts

                producer.send(args.topic, key=session_key, value=event)
                sent += 1
                batch_count += 1

                # Fixed-rate throttling every 100 messages
                if args.speedup <= 0 and args.rate > 0 and batch_count >= batch_size:
                    time.sleep(batch_size / args.rate)
                    batch_count = 0

                if sent % 5000 == 0:
                    elapsed = max(time.time() - start_time, 0.001)
                    print(f"[producer] Sent {sent} messages ({sent / elapsed:.1f} msg/s)")

            if _stop_requested or (args.max_rows > 0 and sent >= args.max_rows):
                break
    finally:
        producer.flush()
        producer.close()

    elapsed = max(time.time() - start_time, 0.001)
    print(f"[producer] Done. Total sent: {sent} messages in {elapsed:.2f}s ({sent / elapsed:.1f} msg/s).")
    return 0


if __name__ == "__main__":
    sys.exit(main())

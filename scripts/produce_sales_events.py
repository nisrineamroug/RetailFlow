import argparse
import json
import logging
import random
import subprocess
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional, Sequence


REPOSITORY_ROOT = Path(__file__).resolve().parent.parent
REFERENCE_PATH = (
    REPOSITORY_ROOT / "lakehouse" / "reference" / "historical_sales_events.json"
)
TOPIC = "retailflow.sales.events"
STORE_IDS = ("STORE_01", "STORE_02", "STORE_03")


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Publish synthetic sales events sampled from UCI retail history."
    )
    parser.add_argument(
        "--events-per-hour",
        type=int,
        default=10000,
        help="Target event rate; the default mirrors the project estimate.",
    )
    parser.add_argument(
        "--max-events",
        type=int,
        help="Stop after this many events; omit for continuous publishing.",
    )
    parser.add_argument("--seed", type=int, default=42)
    return parser.parse_args(argv)


def load_reference() -> list:
    if not REFERENCE_PATH.is_file():
        raise FileNotFoundError(
            "Historical event reference is missing. Run the historical ingestion job first."
        )
    with REFERENCE_PATH.open("r", encoding="utf-8") as reference_file:
        records = json.load(reference_file)
    if not isinstance(records, list) or not records:
        raise ValueError(f"No usable event reference records in {REFERENCE_PATH}")
    return records


def ensure_topic() -> None:
    subprocess.run(
        [
            "docker",
            "compose",
            "exec",
            "-T",
            "kafka",
            "/opt/kafka/bin/kafka-topics.sh",
            "--bootstrap-server",
            "kafka:9092",
            "--create",
            "--if-not-exists",
            "--topic",
            TOPIC,
            "--partitions",
            "3",
            "--replication-factor",
            "1",
        ],
        cwd=str(REPOSITORY_ROOT),
        check=True,
    )


def make_event(reference: dict, randomizer: random.Random) -> dict:
    return {
        "transaction_id": uuid.uuid4().hex,
        "product_id": reference["product_id"],
        "product_name": reference["product_name"],
        "quantity": reference["quantity"],
        "unit_price": float(reference["unit_price"]),
        "event_timestamp": datetime.now(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z"),
        "store_id": randomizer.choice(STORE_IDS),
        "source_system": "simulated_retail_sales",
        "reference_dataset": "UCI Online Retail II",
        "synthetic_fields": [
            "transaction_id",
            "event_timestamp",
            "store_id",
        ],
    }


def main(argv: Optional[Sequence[str]] = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    args = parse_args(argv)
    if args.events_per_hour <= 0:
        raise ValueError("--events-per-hour must be greater than zero")
    if args.max_events is not None and args.max_events <= 0:
        raise ValueError("--max-events must be greater than zero")

    reference = load_reference()
    randomizer = random.Random(args.seed)
    logging.info("Loaded %s historical reference rows", len(reference))
    ensure_topic()

    producer = subprocess.Popen(
        [
            "docker",
            "compose",
            "exec",
            "-T",
            "kafka",
            "/opt/kafka/bin/kafka-console-producer.sh",
            "--bootstrap-server",
            "kafka:9092",
            "--topic",
            TOPIC,
        ],
        cwd=str(REPOSITORY_ROOT),
        stdin=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        bufsize=1,
    )
    interval_seconds = 3600.0 / args.events_per_hour
    event_count = 0
    try:
        while args.max_events is None or event_count < args.max_events:
            if producer.poll() is not None:
                raise RuntimeError("Kafka console producer exited before publishing events")
            event = make_event(randomizer.choice(reference), randomizer)
            producer.stdin.write(json.dumps(event, separators=(",", ":"), ensure_ascii=False))
            producer.stdin.write("\n")
            producer.stdin.flush()
            event_count += 1
            if event_count % 100 == 0:
                logging.info("Published %s events", event_count)
            if args.max_events is None or event_count < args.max_events:
                time.sleep(interval_seconds)
    except KeyboardInterrupt:
        logging.info("Stopping after %s events", event_count)
    finally:
        if producer.stdin and not producer.stdin.closed:
            try:
                producer.stdin.close()
            except BrokenPipeError:
                pass

    return_code = producer.wait(timeout=30)
    if return_code != 0:
        raise subprocess.CalledProcessError(return_code, producer.args)
    logging.info("Published %s events to %s", event_count, TOPIC)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

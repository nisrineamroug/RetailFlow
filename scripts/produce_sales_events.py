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
REFERENCE_PATH = REPOSITORY_ROOT / "lakehouse" / "reference" / "historical_sales_events.json"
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
    parser.add_argument(
        "--reference",
        type=Path,
        default=REFERENCE_PATH,
        help="Path to the non-PII historical sample used by the simulator.",
    )
    parser.add_argument(
        "--bootstrap-servers",
        help="Publish directly to Kafka instead of using docker compose exec.",
    )
    parser.add_argument(
        "--wait-for-reference",
        action="store_true",
        help="Wait for historical ingestion to create the reference sample.",
    )
    return parser.parse_args(argv)


def load_reference(reference_path: Path, wait: bool = False) -> list:
    while not reference_path.is_file():
        if not wait:
            raise FileNotFoundError(
                "Historical event reference is missing. Run the historical ingestion job first."
            )
        logging.info("Waiting for historical event reference at %s", reference_path)
        time.sleep(10)

    with reference_path.open("r", encoding="utf-8") as reference_file:
        records = json.load(reference_file)
    if not isinstance(records, list) or not records:
        raise ValueError(f"No usable event reference records in {reference_path}")
    return records


def ensure_topic(bootstrap_servers: Optional[str] = None) -> None:
    if bootstrap_servers:
        from kafka.admin import KafkaAdminClient, NewTopic
        from kafka.errors import TopicAlreadyExistsError

        admin = KafkaAdminClient(bootstrap_servers=bootstrap_servers)
        try:
            try:
                admin.create_topics(
                    [NewTopic(name=TOPIC, num_partitions=3, replication_factor=1)]
                )[TOPIC].result()
            except TopicAlreadyExistsError:
                pass
        finally:
            admin.close()
        return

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

    reference = load_reference(args.reference, args.wait_for_reference)
    randomizer = random.Random(args.seed)
    logging.info("Loaded %s historical reference rows", len(reference))
    ensure_topic(args.bootstrap_servers)

    kafka_producer = None
    process = None
    if args.bootstrap_servers:
        from kafka import KafkaProducer

        kafka_producer = KafkaProducer(
            bootstrap_servers=args.bootstrap_servers,
            acks="all",
            retries=5,
            value_serializer=lambda event: json.dumps(
                event, separators=(",", ":"), ensure_ascii=False
            ).encode("utf-8"),
        )
    else:
        process = subprocess.Popen(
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
            if process and process.poll() is not None:
                raise RuntimeError("Kafka console producer exited before publishing events")
            event = make_event(randomizer.choice(reference), randomizer)
            if kafka_producer:
                kafka_producer.send(TOPIC, event).get(timeout=30)
            else:
                process.stdin.write(
                    json.dumps(event, separators=(",", ":"), ensure_ascii=False)
                )
                process.stdin.write("\n")
                process.stdin.flush()
            event_count += 1
            if event_count % 100 == 0:
                logging.info("Published %s events", event_count)
            if args.max_events is None or event_count < args.max_events:
                time.sleep(interval_seconds)
    except KeyboardInterrupt:
        logging.info("Stopping after %s events", event_count)
    finally:
        if kafka_producer:
            kafka_producer.flush(timeout=30)
            kafka_producer.close(timeout=30)
        elif process and process.stdin and not process.stdin.closed:
            try:
                process.stdin.close()
            except BrokenPipeError:
                pass

    if process:
        return_code = process.wait(timeout=30)
        if return_code != 0:
            raise subprocess.CalledProcessError(return_code, process.args)
    logging.info("Published %s events to %s", event_count, TOPIC)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

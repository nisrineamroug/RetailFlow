import argparse
import logging
import time
from pathlib import Path
from typing import Optional, Sequence

from pyspark.sql import SparkSession


STREAM_TABLES = ("realtime_sales", "postgres_cdc")


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Wait for the continuous Kafka consumers to commit initial Bronze data."
    )
    parser.add_argument(
        "--lakehouse-root",
        type=Path,
        default=Path("/opt/spark/work/lakehouse"),
    )
    parser.add_argument("--timeout-seconds", type=int, default=900)
    parser.add_argument("--poll-seconds", type=int, default=10)
    return parser.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    args = parse_args(argv)
    if args.timeout_seconds <= 0 or args.poll_seconds <= 0:
        raise ValueError("Timeout and poll intervals must be greater than zero.")

    spark = SparkSession.builder.appName("RetailFlowWaitForStreams").getOrCreate()
    try:
        deadline = time.monotonic() + args.timeout_seconds
        while True:
            missing = []
            for table_name in STREAM_TABLES:
                table_path = args.lakehouse_root / "bronze" / table_name
                if not (table_path / "_delta_log").is_dir():
                    missing.append(table_name)
                    continue
                if spark.read.format("delta").load(str(table_path)).limit(1).count() == 0:
                    missing.append(table_name)
            if not missing:
                logging.info("Continuous stream Bronze tables have initial records.")
                return 0
            if time.monotonic() >= deadline:
                raise TimeoutError(
                    "Timed out waiting for Bronze stream data in: "
                    + ", ".join(missing)
                )
            logging.info(
                "Waiting for records in Bronze stream tables: %s",
                ", ".join(missing),
            )
            time.sleep(args.poll_seconds)
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())

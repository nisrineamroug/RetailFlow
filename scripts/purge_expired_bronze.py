import argparse
import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Optional, Sequence

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, to_timestamp


BRONZE_TABLES = (
    "historical_sales",
    "realtime_sales",
    "postgres_cdc",
)
RETENTION_DAYS = 90
VACUUM_RETENTION_HOURS = 168


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Preview or purge Bronze rows past the 90-day retention period."
    )
    parser.add_argument(
        "--lakehouse-root",
        type=Path,
        default=Path("/opt/spark/work/lakehouse"),
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Delete expired Bronze rows and vacuum files eligible after 7 days.",
    )
    return parser.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    args = parse_args(argv)
    cutoff = (
        datetime.now(timezone.utc) - timedelta(days=RETENTION_DAYS)
    ).replace(tzinfo=None, microsecond=0)
    cutoff_string = cutoff.strftime("%Y-%m-%d %H:%M:%S")

    spark = (
        SparkSession.builder.appName("RetailFlowBronzeRetention")
        .config("spark.sql.session.timeZone", "UTC")
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension",
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .getOrCreate()
    )
    try:
        cutoff_literal = to_timestamp(lit(cutoff_string))
        for table_name in BRONZE_TABLES:
            table_path = args.lakehouse_root / "bronze" / table_name
            if not table_path.is_dir():
                logging.info(
                    "Skipping uninitialized Bronze table %s at %s",
                    table_name,
                    table_path,
                )
                continue

            table = DeltaTable.forPath(spark, str(table_path))
            expired_condition = col("ingested_at") < cutoff_literal
            expired_count = (
                spark.read.format("delta")
                .load(str(table_path))
                .filter(expired_condition)
                .count()
            )
            print(f"{table_name}_expired_rows={expired_count}")

            if not args.apply:
                continue

            if expired_count:
                table.delete(f"ingested_at < TIMESTAMP '{cutoff_string}'")
            remaining_expired = (
                spark.read.format("delta")
                .load(str(table_path))
                .filter(expired_condition)
                .count()
            )
            if remaining_expired:
                raise RuntimeError(
                    f"{table_name} still contains {remaining_expired} expired rows"
                )

            vacuumed_files = table.vacuum(VACUUM_RETENTION_HOURS).count()
            print(f"{table_name}_expired_rows_remaining={remaining_expired}")
            print(f"{table_name}_vacuumed_files={vacuumed_files}")
    finally:
        spark.stop()

    if not args.apply:
        print("dry_run=true; no Bronze records or files were deleted")
    else:
        print(
            "dry_run=false; Bronze rows older than 90 days were deleted. "
            "Unreferenced files were vacuumed only after Delta's 7-day safety retention."
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

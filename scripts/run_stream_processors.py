"""Run every continuous RetailFlow streaming query in one Spark application.

* ``bronze_realtime_sales``: Kafka sales events -> Delta Bronze
* ``bronze_postgres_cdc``: Debezium CDC -> Delta Bronze
* ``speed_stock_alerts``: CDC stock x Gold forecast -> PostgreSQL alerts

Each query keeps its own checkpoint (the same paths the standalone scripts
use), so switching between this runner and the individual scripts never
replays or skips Kafka offsets. Sharing one driver JVM instead of three saves
about 1.5 GB of memory on a single-node Docker host. If any query fails, the
process exits non-zero and Docker restarts it; checkpoints make that safe.
"""

import argparse
import logging
from pathlib import Path
from typing import Optional, Sequence

from pyspark.sql import SparkSession

from ingest_inventory_cdc import start_cdc_stream
from ingest_sales_stream import start_sales_stream
from stream_stock_alerts import start_alert_stream


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run the Bronze consumers and the speed layer in one Spark app."
    )
    parser.add_argument(
        "--lakehouse-root",
        type=Path,
        default=Path("/opt/spark/work/lakehouse"),
    )
    parser.add_argument("--bootstrap-servers", default="kafka:9092")
    parser.add_argument("--bronze-trigger-interval", default="5 seconds")
    parser.add_argument("--alert-trigger-interval", default="10 seconds")
    return parser.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    args = parse_args(argv)
    spark = (
        SparkSession.builder.appName("RetailFlowStreamProcessors")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        # Let the three queries' micro-batches share the cores fairly.
        .config("spark.scheduler.mode", "FAIR")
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
        queries = [
            start_sales_stream(
                spark, args.lakehouse_root, trigger_interval=args.bronze_trigger_interval
            ),
            start_cdc_stream(
                spark, args.lakehouse_root, trigger_interval=args.bronze_trigger_interval
            ),
            start_alert_stream(
                spark,
                args.lakehouse_root,
                args.bootstrap_servers,
                trigger_interval=args.alert_trigger_interval,
            ),
        ]
        logging.info(
            "Started streaming queries: %s", ", ".join(query.name for query in queries)
        )
        # Raises if any query terminates with an error.
        spark.streams.awaitAnyTermination()
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

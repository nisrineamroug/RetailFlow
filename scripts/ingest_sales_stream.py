import argparse
import logging
from pathlib import Path
from typing import Optional, Sequence

from pyspark.sql import SparkSession
from pyspark.sql.streaming import StreamingQuery
from pyspark.sql.functions import col, current_timestamp, from_json, lit, when
from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)


TOPIC = "retailflow.sales.events"
EVENT_SCHEMA = StructType(
    [
        StructField("transaction_id", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("product_name", StringType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("unit_price", DoubleType(), True),
        StructField("event_timestamp", StringType(), True),
        StructField("store_id", StringType(), True),
        StructField("source_system", StringType(), True),
        StructField("reference_dataset", StringType(), True),
        StructField("synthetic_fields", ArrayType(StringType()), True),
    ]
)


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Consume Kafka sales events into the Delta Bronze layer."
    )
    parser.add_argument(
        "--lakehouse-root",
        type=Path,
        default=Path("/opt/spark/work/lakehouse"),
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Process currently available events and exit.",
    )
    parser.add_argument(
        "--trigger-interval",
        default="5 seconds",
        help="Processing-time trigger interval for continuous mode.",
    )
    return parser.parse_args(argv)


def start_sales_stream(
    spark: SparkSession,
    lakehouse_root: Path,
    once: bool = False,
    trigger_interval: str = "5 seconds",
) -> StreamingQuery:
    """Start the Kafka sales -> Delta Bronze query on an existing session."""
    bronze_path = lakehouse_root / "bronze" / "realtime_sales"
    checkpoint_path = lakehouse_root / "checkpoints" / "realtime_sales"
    kafka_events = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9092")
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", "1000")
        .load()
        .select(
            col("value").cast("string").alias("raw_event_json"),
            col("topic").alias("kafka_topic"),
            col("partition").alias("kafka_partition"),
            col("offset").alias("kafka_offset"),
        )
    )
    parsed_events = kafka_events.withColumn(
        "event", from_json(col("raw_event_json"), EVENT_SCHEMA)
    )
    bronze_events = parsed_events.select(
        "raw_event_json",
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        col("event.transaction_id").alias("transaction_id"),
        col("event.product_id").alias("product_id"),
        col("event.product_name").alias("product_name"),
        col("event.quantity").alias("quantity"),
        col("event.unit_price").alias("unit_price"),
        col("event.event_timestamp").alias("event_timestamp"),
        col("event.store_id").alias("store_id"),
        col("event.source_system").alias("source_system"),
        col("event.reference_dataset").alias("reference_dataset"),
        col("event.synthetic_fields").alias("synthetic_fields"),
        when(col("event").isNull(), lit("invalid_json"))
        .otherwise(lit("valid"))
        .alias("parse_status"),
        current_timestamp().alias("ingested_at"),
    )

    writer = (
        bronze_events.writeStream.format("delta")
        .outputMode("append")
        .queryName("bronze_realtime_sales")
        .option("checkpointLocation", str(checkpoint_path))
    )
    if once:
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime=trigger_interval)
    return writer.start(str(bronze_path))


def main(argv: Optional[Sequence[str]] = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    args = parse_args(argv)
    bronze_path = args.lakehouse_root / "bronze" / "realtime_sales"

    spark = (
        SparkSession.builder.appName("RetailFlowRealtimeBronze")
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
        query = start_sales_stream(
            spark, args.lakehouse_root, args.once, args.trigger_interval
        )
        query.awaitTermination()
        if args.once:
            stored_events = spark.read.format("delta").load(str(bronze_path))
            total_rows = stored_events.count()
            invalid_json_rows = stored_events.filter(
                col("parse_status") == "invalid_json"
            ).count()
            print(f"rows_stored={total_rows}")
            print(f"invalid_json_rows={invalid_json_rows}")
            print(f"delta_path={bronze_path}")
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

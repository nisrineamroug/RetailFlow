import argparse
import logging
from pathlib import Path
from typing import Optional, Sequence

from pyspark.sql import SparkSession
from pyspark.sql.streaming import StreamingQuery
from pyspark.sql.functions import col, current_timestamp, from_json, lit, when
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)


TOPIC_PATTERN = r"retailflow\.public\.(products|inventory)"
RECORD_SCHEMA = StructType(
    [
        StructField("product_id", StringType(), True),
        StructField("product_name", StringType(), True),
        StructField("price", DoubleType(), True),
        StructField("store_id", StringType(), True),
        StructField("stock_quantity", IntegerType(), True),
        StructField("updated_at", StringType(), True),
    ]
)
PAYLOAD_SCHEMA = StructType(
    [
        StructField("before", RECORD_SCHEMA, True),
        StructField("after", RECORD_SCHEMA, True),
        StructField(
            "source",
            StructType(
                [
                    StructField("version", StringType(), True),
                    StructField("connector", StringType(), True),
                    StructField("name", StringType(), True),
                    StructField("ts_ms", LongType(), True),
                    StructField("db", StringType(), True),
                    StructField("schema", StringType(), True),
                    StructField("table", StringType(), True),
                    StructField("snapshot", StringType(), True),
                ]
            ),
            True,
        ),
        StructField("op", StringType(), True),
        StructField("ts_ms", LongType(), True),
    ]
)
ENVELOPE_SCHEMA = StructType(
    [
        StructField("payload", PAYLOAD_SCHEMA, True),
    ]
)


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Consume Debezium product and inventory changes into Delta Bronze."
    )
    parser.add_argument(
        "--lakehouse-root",
        type=Path,
        default=Path("/opt/spark/work/lakehouse"),
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Process currently available CDC events and exit.",
    )
    parser.add_argument(
        "--trigger-interval",
        default="5 seconds",
        help="Processing-time trigger interval for continuous mode.",
    )
    return parser.parse_args(argv)


def start_cdc_stream(
    spark: SparkSession,
    lakehouse_root: Path,
    once: bool = False,
    trigger_interval: str = "5 seconds",
) -> StreamingQuery:
    """Start the Debezium CDC -> Delta Bronze query on an existing session."""
    bronze_path = lakehouse_root / "bronze" / "postgres_cdc"
    checkpoint_path = lakehouse_root / "checkpoints" / "postgres_cdc"
    kafka_events = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9092")
        .option("subscribePattern", TOPIC_PATTERN)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", "1000")
        .load()
        .select(
            col("value").cast("string").alias("raw_cdc_json"),
            col("topic").alias("kafka_topic"),
            col("partition").alias("kafka_partition"),
            col("offset").alias("kafka_offset"),
        )
    )
    parsed_events = kafka_events.withColumn(
        "event", from_json(col("raw_cdc_json"), ENVELOPE_SCHEMA)
    )
    bronze_events = parsed_events.select(
        "raw_cdc_json",
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        col("event.payload.source.db").alias("source_database"),
        col("event.payload.source.schema").alias("source_schema"),
        col("event.payload.source.table").alias("source_table"),
        col("event.payload.source.snapshot").alias("snapshot"),
        col("event.payload.op").alias("operation"),
        col("event.payload.ts_ms").alias("event_timestamp_ms"),
        col("event.payload.before").alias("before_record"),
        col("event.payload.after").alias("after_record"),
        when(
            col("event.payload").isNull()
            | col("event.payload.source.table").isNull()
            | col("event.payload.op").isNull(),
            lit("invalid_json"),
        )
        .otherwise(lit("valid"))
        .alias("parse_status"),
        current_timestamp().alias("ingested_at"),
    )

    writer = (
        bronze_events.writeStream.format("delta")
        .outputMode("append")
        .queryName("bronze_postgres_cdc")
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
    bronze_path = args.lakehouse_root / "bronze" / "postgres_cdc"

    spark = (
        SparkSession.builder.appName("RetailFlowPostgresCdcBronze")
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
        query = start_cdc_stream(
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

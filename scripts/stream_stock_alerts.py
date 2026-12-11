"""Lambda speed layer: real-time stock status and stockout alerts.

Consumes Debezium inventory changes from Kafka, keeps the latest stock per
product/store, merges it with the batch layer's Gold store forecast (the
serving view produced daily by ``build_gold_ml.py``), and upserts the result
into PostgreSQL for Grafana and Superset:

* ``analytics.realtime_stock_status``: one row per product/store with live
  stock, the latest forecast, days of cover and alert level.
* ``analytics.realtime_stock_alerts``: an append-only log written whenever a
  product/store enters (or escalates within) an actionable alert level.

Alert levels come from ``retailflow_rules``, the module shared with the batch
path, so both paths classify risk identically. When the batch layer publishes
a new forecast version, every known product/store is re-scored.
"""

import argparse
import logging
import os
from datetime import timezone
from pathlib import Path
from typing import Iterable, List, Optional, Sequence

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql.streaming import StreamingQuery
from pyspark.sql.functions import (
    coalesce,
    col,
    datediff,
    from_json,
    lit,
    row_number,
    to_timestamp,
)
from pyspark.sql.types import (
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from retailflow_rules import (
    ACTIONABLE_ALERT_LEVELS,
    FORECAST_HORIZON_DAYS,
    apply_stock_risk_rules,
)


TOPIC = "retailflow.public.inventory"
ALERT_RETENTION_DAYS = 90
RECORD_SCHEMA = StructType(
    [
        StructField("product_id", StringType(), True),
        StructField("store_id", StringType(), True),
        StructField("stock_quantity", IntegerType(), True),
        StructField("updated_at", StringType(), True),
    ]
)
ENVELOPE_SCHEMA = StructType(
    [
        StructField(
            "payload",
            StructType(
                [
                    StructField("before", RECORD_SCHEMA, True),
                    StructField("after", RECORD_SCHEMA, True),
                    StructField("op", StringType(), True),
                    StructField("ts_ms", LongType(), True),
                ]
            ),
            True,
        )
    ]
)
STATUS_COLUMNS = (
    "product_id",
    "store_id",
    "stock_quantity",
    "stock_updated_at",
    "cdc_operation",
    "forecast_units_7d",
    "forecast_end_date",
    "predicted_shortage_units",
    "stockout_risk",
    "days_of_cover",
    "alert_level",
    "forecast_model",
    "store_allocation_method",
    "kafka_offset",
)
STATUS_TEMPLATE = (
    "(%s, %s, %s::integer, %s::timestamptz, %s, %s::bigint, %s::date, "
    "%s::bigint, %s::boolean, %s::double precision, %s, %s, %s, %s::bigint)"
)
DDL = (
    "CREATE SCHEMA IF NOT EXISTS analytics",
    """
    CREATE TABLE IF NOT EXISTS analytics.realtime_stock_status (
        product_id VARCHAR(32) NOT NULL,
        store_id VARCHAR(32) NOT NULL,
        stock_quantity INTEGER,
        stock_updated_at TIMESTAMPTZ NOT NULL,
        cdc_operation VARCHAR(1),
        forecast_units_7d BIGINT,
        forecast_end_date DATE,
        predicted_shortage_units BIGINT,
        stockout_risk BOOLEAN,
        days_of_cover DOUBLE PRECISION,
        alert_level VARCHAR(16) NOT NULL,
        forecast_model TEXT,
        store_allocation_method TEXT,
        kafka_offset BIGINT,
        processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        PRIMARY KEY (product_id, store_id)
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS realtime_stock_status_alert_level_idx
        ON analytics.realtime_stock_status (alert_level)
    """,
    """
    CREATE TABLE IF NOT EXISTS analytics.realtime_stock_alerts (
        alert_id BIGSERIAL PRIMARY KEY,
        product_id VARCHAR(32) NOT NULL,
        store_id VARCHAR(32) NOT NULL,
        alert_level VARCHAR(16) NOT NULL,
        previous_alert_level VARCHAR(16),
        stock_quantity INTEGER,
        forecast_units_7d BIGINT,
        days_of_cover DOUBLE PRECISION,
        stock_updated_at TIMESTAMPTZ NOT NULL,
        detected_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS realtime_stock_alerts_detected_at_idx
        ON analytics.realtime_stock_alerts (detected_at)
    """,
)


def upsert_sql() -> str:
    columns = ", ".join(STATUS_COLUMNS)
    updates = ",\n            ".join(
        f"{name} = EXCLUDED.{name}"
        for name in STATUS_COLUMNS
        if name not in ("product_id", "store_id")
    )
    actionable = ", ".join(f"'{level}'" for level in ACTIONABLE_ALERT_LEVELS)
    # Data-modifying CTEs all see the pre-statement snapshot, so `previous`
    # holds the alert level before this upsert.
    return f"""
    WITH incoming ({columns}) AS (
        VALUES %s
    ),
    previous AS (
        SELECT status.product_id, status.store_id, status.alert_level
        FROM analytics.realtime_stock_status AS status
        JOIN incoming USING (product_id, store_id)
    ),
    upserted AS (
        INSERT INTO analytics.realtime_stock_status AS target ({columns}, processed_at)
        SELECT {columns}, NOW() FROM incoming
        ON CONFLICT (product_id, store_id) DO UPDATE SET
            {updates},
            processed_at = EXCLUDED.processed_at
        WHERE EXCLUDED.stock_updated_at >= target.stock_updated_at
        RETURNING target.product_id, target.store_id, target.alert_level,
                  target.stock_quantity, target.forecast_units_7d,
                  target.days_of_cover, target.stock_updated_at,
                  target.processed_at
    )
    INSERT INTO analytics.realtime_stock_alerts (
        product_id, store_id, alert_level, previous_alert_level,
        stock_quantity, forecast_units_7d, days_of_cover,
        stock_updated_at, detected_at
    )
    SELECT upserted.product_id, upserted.store_id, upserted.alert_level,
           previous.alert_level, upserted.stock_quantity,
           upserted.forecast_units_7d, upserted.days_of_cover,
           upserted.stock_updated_at, upserted.processed_at
    FROM upserted
    LEFT JOIN previous USING (product_id, store_id)
    WHERE upserted.alert_level IN ({actionable})
      AND upserted.alert_level IS DISTINCT FROM previous.alert_level
    """


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Speed layer: merge live CDC stock with Gold forecasts into alerts."
    )
    parser.add_argument(
        "--lakehouse-root",
        type=Path,
        default=Path("/opt/spark/work/lakehouse"),
    )
    parser.add_argument("--bootstrap-servers", default="kafka:9092")
    parser.add_argument("--trigger-interval", default="10 seconds")
    parser.add_argument(
        "--once",
        action="store_true",
        help="Process currently available CDC events and exit.",
    )
    return parser.parse_args(argv)


def connect():
    return psycopg2.connect(
        host=os.environ.get("POSTGRES_HOST", "postgres"),
        port=int(os.environ.get("POSTGRES_PORT", "5432")),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        connect_timeout=10,
    )


def delta_version(table_path: Path) -> Optional[int]:
    log_dir = table_path / "_delta_log"
    if not log_dir.is_dir():
        return None
    versions = [
        int(entry.stem)
        for entry in log_dir.glob("*.json")
        if entry.stem.isdigit()
    ]
    return max(versions) if versions else None


def parse_changes(kafka_batch: DataFrame) -> DataFrame:
    """Latest inventory change per product/store within one micro-batch."""
    parsed = kafka_batch.select(
        from_json(col("value").cast("string"), ENVELOPE_SCHEMA).alias("event"),
        col("partition").alias("kafka_partition"),
        col("offset").alias("kafka_offset"),
    ).filter(col("event.payload.op").isin("r", "c", "u", "d"))
    changes = parsed.select(
        coalesce(
            col("event.payload.after.product_id"),
            col("event.payload.before.product_id"),
        ).alias("product_id"),
        coalesce(
            col("event.payload.after.store_id"),
            col("event.payload.before.store_id"),
        ).alias("store_id"),
        col("event.payload.after.stock_quantity").alias("stock_quantity"),
        coalesce(
            to_timestamp(col("event.payload.after.updated_at")),
            (col("event.payload.ts_ms") / 1000).cast("timestamp"),
        ).alias("stock_updated_at"),
        col("event.payload.op").alias("cdc_operation"),
        "kafka_partition",
        "kafka_offset",
    ).filter(col("product_id").isNotNull() & col("store_id").isNotNull())
    latest = Window.partitionBy("product_id", "store_id").orderBy(
        col("kafka_partition").desc(), col("kafka_offset").desc()
    )
    return (
        changes.withColumn("change_rank", row_number().over(latest))
        .filter(col("change_rank") == 1)
        .drop("change_rank", "kafka_partition")
    )


def load_forecasts(spark: SparkSession, table_path: Path) -> Optional[DataFrame]:
    if delta_version(table_path) is None:
        return None
    return spark.read.format("delta").load(str(table_path)).select(
        "product_id",
        "store_id",
        "forecast_units_7d",
        "forecast_end_date",
        (datediff(col("forecast_end_date"), col("forecast_start_date")) + 1).alias(
            "forecast_horizon_days"
        ),
        col("model_name").alias("forecast_model"),
        "store_allocation_method",
    )


def score(stock: DataFrame, forecasts: Optional[DataFrame]) -> DataFrame:
    if forecasts is None:
        enriched = (
            stock.withColumn("forecast_units_7d", lit(None).cast("long"))
            .withColumn("forecast_end_date", lit(None).cast("date"))
            .withColumn("forecast_horizon_days", lit(FORECAST_HORIZON_DAYS))
            .withColumn("forecast_model", lit(None).cast("string"))
            .withColumn("store_allocation_method", lit(None).cast("string"))
        )
    else:
        enriched = stock.join(forecasts, ["product_id", "store_id"], "left")
    enriched = enriched.withColumn(
        "forecast_horizon_days",
        coalesce(col("forecast_horizon_days"), lit(FORECAST_HORIZON_DAYS)),
    )
    return apply_stock_risk_rules(
        enriched,
        stock_column="stock_quantity",
        forecast_column="forecast_units_7d",
        horizon_days=col("forecast_horizon_days"),
    ).select(*STATUS_COLUMNS)


def status_rows(frame: DataFrame) -> List[tuple]:
    rows = []
    for row in frame.collect():
        values = row.asDict()
        updated_at = values["stock_updated_at"]
        if updated_at is not None and updated_at.tzinfo is None:
            # The Spark session runs in UTC, so naive timestamps are UTC.
            values["stock_updated_at"] = updated_at.replace(tzinfo=timezone.utc)
        rows.append(tuple(values[name] for name in STATUS_COLUMNS))
    return rows


def write_status(connection, rows: Iterable[tuple]) -> int:
    rows = list(rows)
    if not rows:
        return 0
    with connection.cursor() as cursor:
        execute_values(
            cursor, upsert_sql(), rows, template=STATUS_TEMPLATE, page_size=1000
        )
    return len(rows)


def delete_status(connection, keys: Sequence[tuple]) -> None:
    if not keys:
        return
    with connection.cursor() as cursor:
        execute_values(
            cursor,
            """
            DELETE FROM analytics.realtime_stock_status AS status
            USING (VALUES %s) AS removed (product_id, store_id)
            WHERE status.product_id = removed.product_id
              AND status.store_id = removed.store_id
            """,
            keys,
        )


class StockAlertSink:
    """foreachBatch sink; runs on the driver, one micro-batch at a time."""

    def __init__(self, spark: SparkSession, lakehouse_root: Path):
        self.spark = spark
        self.forecast_path = lakehouse_root / "gold" / "demand_forecasts_by_store"
        self.scored_forecast_version: Optional[int] = None
        self.batches_since_cleanup = 0

    def rescore_all(self, connection, forecasts: Optional[DataFrame]) -> int:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT product_id, store_id, stock_quantity, stock_updated_at,
                       cdc_operation, kafka_offset
                FROM analytics.realtime_stock_status
                """
            )
            current = cursor.fetchall()
        if not current:
            return 0
        current_frame = self.spark.createDataFrame(
            current,
            "product_id string, store_id string, stock_quantity int, "
            "stock_updated_at timestamp, cdc_operation string, kafka_offset long",
        )
        return write_status(connection, status_rows(score(current_frame, forecasts)))

    def __call__(self, kafka_batch: DataFrame, batch_id: int) -> None:
        changes = parse_changes(kafka_batch).persist()
        try:
            forecast_version = delta_version(self.forecast_path)
            forecasts = load_forecasts(self.spark, self.forecast_path)
            if forecasts is not None:
                forecasts = forecasts.persist()
            deleted = [
                (row.product_id, row.store_id)
                for row in changes.filter(col("cdc_operation") == "d")
                .select("product_id", "store_id")
                .collect()
            ]
            live = changes.filter(col("cdc_operation") != "d")
            connection = connect()
            try:
                with connection:
                    written = write_status(
                        connection, status_rows(score(live, forecasts))
                    )
                    delete_status(connection, deleted)
                rescored = 0
                if forecast_version != self.scored_forecast_version:
                    with connection:
                        rescored = self.rescore_all(connection, forecasts)
                    logging.info(
                        "Forecast version %s -> %s; re-scored %s product/store rows.",
                        self.scored_forecast_version,
                        forecast_version,
                        rescored,
                    )
                    self.scored_forecast_version = forecast_version
                self.batches_since_cleanup += 1
                if self.batches_since_cleanup >= 360:
                    with connection, connection.cursor() as cursor:
                        cursor.execute(
                            "DELETE FROM analytics.realtime_stock_alerts "
                            "WHERE detected_at < NOW() - %s * INTERVAL '1 day'",
                            (ALERT_RETENTION_DAYS,),
                        )
                    self.batches_since_cleanup = 0
            finally:
                connection.close()
            if forecasts is not None:
                forecasts.unpersist()
            logging.info(
                "Batch %s: upserted=%s deleted=%s forecast_version=%s",
                batch_id,
                written,
                len(deleted),
                forecast_version,
            )
        finally:
            changes.unpersist()


def ensure_tables() -> None:
    for name in ("POSTGRES_DB", "POSTGRES_USER", "POSTGRES_PASSWORD"):
        if not os.environ.get(name):
            raise RuntimeError(f"Missing database environment variable: {name}")
    connection = connect()
    try:
        with connection, connection.cursor() as cursor:
            for statement in DDL:
                cursor.execute(statement)
    finally:
        connection.close()


def start_alert_stream(
    spark: SparkSession,
    lakehouse_root: Path,
    bootstrap_servers: str = "kafka:9092",
    once: bool = False,
    trigger_interval: str = "10 seconds",
) -> StreamingQuery:
    """Create the PostgreSQL tables and start the speed-layer query."""
    ensure_tables()
    kafka_changes = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", "20000")
        .load()
    )
    writer = (
        kafka_changes.writeStream.foreachBatch(StockAlertSink(spark, lakehouse_root))
        .queryName("speed_stock_alerts")
        .option(
            "checkpointLocation",
            str(lakehouse_root / "checkpoints" / "speed_stock_alerts"),
        )
    )
    if once:
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime=trigger_interval)
    return writer.start()


def main(argv: Optional[Sequence[str]] = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    args = parse_args(argv)
    spark = (
        SparkSession.builder.appName("RetailFlowSpeedLayerStockAlerts")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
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
        start_alert_stream(
            spark,
            args.lakehouse_root,
            args.bootstrap_servers,
            args.once,
            args.trigger_interval,
        ).awaitTermination()
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

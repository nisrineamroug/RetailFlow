import argparse
import base64
import logging
from decimal import Decimal
from pathlib import Path
from typing import Dict, Optional, Sequence

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import DecimalType
from pyspark.sql.functions import (
    abs as spark_abs,
    col,
    coalesce,
    concat_ws,
    current_timestamp,
    expr,
    get_json_object,
    length,
    lit,
    lower,
    row_number,
    struct,
    to_json,
    to_timestamp,
    trim,
    udf,
    upper,
    when,
)
from pyspark.sql.window import Window


def decode_debezium_decimal(encoded_value: Optional[str]) -> Optional[Decimal]:
    if encoded_value is None:
        return None
    try:
        unscaled_value = int.from_bytes(
            base64.b64decode(encoded_value, validate=True),
            byteorder="big",
            signed=True,
        )
    except (ValueError, TypeError):
        return None
    return Decimal(unscaled_value).scaleb(-2)


debezium_price = udf(decode_debezium_decimal, DecimalType(18, 6))


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Build clean, restartable Delta Silver datasets from Bronze."
    )
    parser.add_argument(
        "--lakehouse-root",
        type=Path,
        default=Path("/opt/spark/work/lakehouse"),
    )
    return parser.parse_args(argv)


def rejected_records(
    frame: DataFrame,
    source_system: str,
    record_id_column: str,
    raw_column: str,
) -> DataFrame:
    return frame.filter(col("rejection_reason").isNotNull()).select(
        col(record_id_column).alias("source_record_id"),
        col(raw_column).alias("raw_record_json"),
        col("rejection_reason"),
        lit(source_system).alias("reject_source"),
        current_timestamp().alias("rejected_at"),
    )


def historical_sales(spark: SparkSession, root: Path) -> tuple:
    bronze = spark.read.format("delta").load(str(root / "bronze" / "historical_sales"))
    line_key = [
        "invoice_id",
        "product_id",
        "quantity",
        "unit_price",
        "invoice_timestamp",
        "customer_id_sha256",
    ]
    window = Window.partitionBy(*line_key).orderBy(
        col("source_sheet"), col("source_row_number")
    )
    typed = (
        bronze.withColumn("invoice_id", trim(col("Invoice")))
        .withColumn("product_id", trim(col("StockCode")))
        .withColumn("product_name", trim(col("Description")))
        .withColumn("quantity", expr("try_cast(Quantity AS INT)"))
        .withColumn("unit_price", expr("try_cast(Price AS DECIMAL(18, 6))"))
        .withColumn(
            "invoice_timestamp",
            to_timestamp(col("invoice_timestamp_normalized")),
        )
        .withColumn(
            "source_record_id",
            concat_ws(
                ":",
                col("source_file"),
                col("source_sheet"),
                col("source_row_number").cast("string"),
            ),
        )
        .withColumn(
            "duplicate_rank",
            row_number().over(window),
        )
        .withColumn(
            "raw_record_json",
            to_json(
                struct(
                    col("Invoice"),
                    col("StockCode"),
                    col("Description"),
                    col("Quantity"),
                    col("InvoiceDate"),
                    col("Price"),
                    col("Country"),
                    col("invoice_timestamp_normalized"),
                    col("source_file"),
                    col("source_sheet"),
                    col("source_row_number"),
                )
            ),
        )
    )
    typed = typed.withColumn(
        "rejection_reason",
        when(col("invoice_id").isNull() | (length(trim(col("invoice_id"))) == 0), "missing_invoice_id")
        .when(col("product_id").isNull() | (length(trim(col("product_id"))) == 0), "missing_product_id")
        .when(col("quantity").isNull(), "invalid_quantity")
        .when(col("quantity") == 0, "zero_quantity")
        .when(col("unit_price").isNull(), "invalid_price")
        .when(col("unit_price") < 0, "negative_price")
        .when(col("invoice_timestamp").isNull(), "invalid_timestamp")
        .when(col("duplicate_rank") > 1, "duplicate_invoice_line")
    ).persist(StorageLevel.MEMORY_AND_DISK)

    silver = typed.filter(col("rejection_reason").isNull()).select(
        "invoice_id",
        "product_id",
        "product_name",
        "quantity",
        "unit_price",
        "invoice_timestamp",
        col("Country").alias("country"),
        when(
            (col("quantity") < 0) | upper(col("invoice_id")).startswith("C"),
            "return",
        )
        .otherwise("sale")
        .alias("transaction_type"),
        (spark_abs(col("quantity")) > 100).alias("quantity_outlier"),
        "source_record_id",
        col("source_system"),
    )
    rejects = rejected_records(
        typed,
        "uci_online_retail_ii",
        "source_record_id",
        "raw_record_json",
    )
    return silver, rejects, typed


def realtime_sales(spark: SparkSession, root: Path) -> tuple:
    bronze = spark.read.format("delta").load(str(root / "bronze" / "realtime_sales"))
    event_window = Window.partitionBy("transaction_id").orderBy(
        "kafka_topic", "kafka_partition", "kafka_offset"
    )
    typed = (
        bronze.withColumn("product_id", trim(col("product_id")))
        .withColumn("store_id", trim(col("store_id")))
        .withColumn("event_timestamp_parsed", to_timestamp(col("event_timestamp")))
        .withColumn("unit_price_decimal", expr("try_cast(unit_price AS DECIMAL(18, 6))"))
        .withColumn(
            "source_record_id",
            concat_ws(
                ":",
                col("kafka_topic"),
                col("kafka_partition").cast("string"),
                col("kafka_offset").cast("string"),
            ),
        )
        .withColumn("duplicate_rank", row_number().over(event_window))
        .withColumn("source_system", lower(col("source_system")))
        .withColumn("rejection_reason", col("parse_status"))
    )
    typed = typed.withColumn(
        "rejection_reason",
        when(~col("parse_status").eqNullSafe("valid"), "invalid_json")
        .when(col("transaction_id").isNull() | (length(trim(col("transaction_id"))) == 0), "missing_transaction_id")
        .when(col("product_id").isNull() | (length(col("product_id")) == 0), "missing_product_id")
        .when(col("quantity").isNull() | (col("quantity") <= 0), "invalid_quantity")
        .when(col("unit_price_decimal").isNull(), "invalid_price")
        .when(col("unit_price_decimal") < 0, "negative_price")
        .when(col("event_timestamp_parsed").isNull(), "invalid_timestamp")
        .when(
            col("store_id").isNull()
            | (length(col("store_id")) == 0)
            | ~col("store_id").rlike(r"^STORE_[0-9]{2}$"),
            "invalid_store_id",
        )
        .when(col("duplicate_rank") > 1, "duplicate_transaction_id")
    )
    silver = typed.filter(col("rejection_reason").isNull()).select(
        "transaction_id",
        "product_id",
        "product_name",
        "quantity",
        col("unit_price_decimal").alias("unit_price"),
        col("event_timestamp_parsed").alias("event_timestamp"),
        "store_id",
        "source_system",
        "reference_dataset",
        "synthetic_fields",
        (col("quantity") > 100).alias("quantity_outlier"),
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
    )
    rejects = rejected_records(
        typed,
        "simulated_retail_sales",
        "source_record_id",
        "raw_event_json",
    )
    return silver, rejects, typed


def postgres_changes(spark: SparkSession, root: Path) -> tuple:
    bronze = spark.read.format("delta").load(str(root / "bronze" / "postgres_cdc"))
    offset_window = Window.partitionBy(
        "kafka_topic", "kafka_partition", "kafka_offset"
    ).orderBy("kafka_offset")
    typed = (
        bronze.withColumn(
            "record",
            coalesce(col("after_record"), col("before_record")),
        )
        .withColumn(
            "source_record_id",
            concat_ws(
                ":",
                col("kafka_topic"),
                col("kafka_partition").cast("string"),
                col("kafka_offset").cast("string"),
            ),
        )
        .withColumn("duplicate_rank", row_number().over(offset_window))
    )
    typed = typed.withColumn(
        "rejection_reason",
        when(~col("parse_status").eqNullSafe("valid"), "invalid_json")
        .when(col("source_table").isNull(), "missing_source_table")
        .when(col("source_table") == "inventory", "valid_inventory_candidate")
        .when(col("source_table") == "products", "valid_product_candidate")
        .otherwise("unsupported_source_table"),
    )

    inventory = typed.filter(col("source_table") == "inventory").withColumn(
        "updated_timestamp",
        to_timestamp(col("record.updated_at")),
    )
    inventory = inventory.withColumn(
        "rejection_reason",
        when(~col("parse_status").eqNullSafe("valid"), "invalid_json")
        .when(col("record.product_id").isNull(), "missing_product_id")
        .when(col("record.store_id").isNull(), "missing_store_id")
        .when(col("record.stock_quantity").isNull(), "invalid_stock_quantity")
        .when(col("record.stock_quantity") < 0, "negative_stock_quantity")
        .when(col("updated_timestamp").isNull(), "invalid_updated_at")
        .when(col("duplicate_rank") > 1, "duplicate_kafka_offset"),
    )
    inventory_silver = inventory.filter(col("rejection_reason").isNull()).select(
        col("record.product_id").alias("product_id"),
        col("record.store_id").alias("store_id"),
        col("record.stock_quantity").alias("stock_quantity"),
        col("updated_timestamp").alias("updated_at"),
        "operation",
        "snapshot",
        "source_database",
        "source_schema",
        "source_table",
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        col("source_record_id"),
    )
    inventory_rejects = rejected_records(
        inventory,
        "postgres_inventory_cdc",
        "source_record_id",
        "raw_cdc_json",
    )

    products = typed.filter(col("source_table") == "products").withColumn(
        "price_decimal",
        debezium_price(
            coalesce(
                get_json_object(col("raw_cdc_json"), "$.payload.after.price"),
                get_json_object(col("raw_cdc_json"), "$.payload.before.price"),
            )
        ),
    )
    products = products.withColumn(
        "rejection_reason",
        when(~col("parse_status").eqNullSafe("valid"), "invalid_json")
        .when(col("record.product_id").isNull(), "missing_product_id")
        .when(
            col("record.product_name").isNull()
            | (length(trim(col("record.product_name"))) == 0),
            "missing_product_name",
        )
        .when(col("price_decimal").isNull(), "invalid_price")
        .when(col("price_decimal") < 0, "negative_price")
        .when(col("duplicate_rank") > 1, "duplicate_kafka_offset"),
    )
    products_silver = products.filter(col("rejection_reason").isNull()).select(
        col("record.product_id").alias("product_id"),
        col("record.product_name").alias("product_name"),
        col("price_decimal").alias("price"),
        "operation",
        "snapshot",
        "source_database",
        "source_schema",
        "source_table",
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        col("source_record_id"),
    )
    products_rejects = rejected_records(
        products,
        "postgres_products_cdc",
        "source_record_id",
        "raw_cdc_json",
    )
    unsupported_rejects = rejected_records(
        typed.filter(
            col("source_table").isNull()
            | ~col("source_table").isin("inventory", "products")
        ),
        "postgres_cdc",
        "source_record_id",
        "raw_cdc_json",
    )
    return (
        inventory_silver,
        products_silver,
        inventory_rejects.unionByName(products_rejects).unionByName(unsupported_rejects),
        typed,
    )


def write_delta(spark: SparkSession, frame: DataFrame, path: Path) -> int:
    (
        frame.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(str(path))
    )
    return spark.read.format("delta").load(str(path)).count()


def main(argv: Optional[Sequence[str]] = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    args = parse_args(argv)
    root = args.lakehouse_root
    silver_root = root / "silver"
    silver_root.mkdir(parents=True, exist_ok=True)

    spark = (
        SparkSession.builder.appName("RetailFlowSilver")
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
    history_all = None
    realtime_all = None
    cdc_all = None
    try:
        history, history_rejects, history_all = historical_sales(spark, root)
        realtime, realtime_rejects, realtime_all = realtime_sales(spark, root)
        inventory, products, cdc_rejects, cdc_all = postgres_changes(spark, root)
        all_rejects = (
            history_rejects.unionByName(realtime_rejects)
            .unionByName(cdc_rejects)
        )

        counts: Dict[str, int] = {}
        counts["historical_sales"] = write_delta(
            spark, history, silver_root / "historical_sales"
        )
        counts["realtime_sales"] = write_delta(
            spark, realtime, silver_root / "realtime_sales"
        )
        counts["inventory_changes"] = write_delta(
            spark, inventory, silver_root / "inventory_changes"
        )
        counts["product_changes"] = write_delta(
            spark, products, silver_root / "product_changes"
        )
        counts["rejected_records"] = write_delta(
            spark, all_rejects, silver_root / "rejected_records"
        )
        for dataset_name, row_count in counts.items():
            print(f"{dataset_name}_rows={row_count}")
        print(f"silver_path={silver_root}")
    finally:
        for frame in (history_all, realtime_all, cdc_all):
            if frame is not None:
                frame.unpersist()
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

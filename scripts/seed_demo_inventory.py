import argparse
import hashlib
import logging
import os
from pathlib import Path
from typing import Optional, Sequence

from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, expr, first, length, trim

from jdbc_utils import open_jdbc_connection


DEFAULT_STORES = ("STORE_01", "STORE_02", "STORE_03")


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Create clearly synthetic per-store inventory for historical products "
            "so CDC and replenishment joins use matching product IDs."
        )
    )
    parser.add_argument(
        "--lakehouse-root",
        type=Path,
        default=Path("/opt/spark/work/lakehouse"),
    )
    return parser.parse_args(argv)


def initial_stock(product_id: str, store_id: str) -> int:
    digest = hashlib.sha256(f"{product_id}:{store_id}".encode("utf-8")).digest()
    return 20 + int.from_bytes(digest[:4], byteorder="big") % 181


def insert_rows(spark: SparkSession, products) -> tuple:
    required = ("POSTGRES_JDBC_URL", "POSTGRES_USER", "POSTGRES_PASSWORD")
    missing = [name for name in required if not os.environ.get(name)]
    if missing:
        raise RuntimeError(f"Missing database environment variables: {missing}")

    connection = open_jdbc_connection(
        spark,
        "org.postgresql.Driver",
        os.environ["POSTGRES_JDBC_URL"],
        os.environ["POSTGRES_USER"],
        os.environ["POSTGRES_PASSWORD"],
    )
    product_attempts = 0
    inventory_attempts = 0
    stores = DEFAULT_STORES
    try:
        connection.setAutoCommit(False)
        product_statement = connection.prepareStatement(
            """
            INSERT INTO products (product_id, product_name, price)
            VALUES (?, ?, ?)
            ON CONFLICT (product_id) DO NOTHING
            """
        )
        inventory_statement = connection.prepareStatement(
            """
            INSERT INTO inventory (product_id, store_id, stock_quantity)
            VALUES (?, ?, ?)
            ON CONFLICT (product_id, store_id) DO NOTHING
            """
        )
        try:
            batch_size = 0
            for product in products.toLocalIterator():
                product_id = product["product_id"]
                product_statement.setString(1, product_id)
                product_statement.setString(
                    2, product["product_name"] or "Unknown product"
                )
                product_statement.setBigDecimal(
                    3, spark._jvm.java.math.BigDecimal(str(product["price"]))
                )
                product_statement.addBatch()

                for store_id in stores:
                    inventory_statement.setString(1, product_id)
                    inventory_statement.setString(2, store_id)
                    inventory_statement.setInt(
                        3, initial_stock(product_id, store_id)
                    )
                    inventory_statement.addBatch()
                batch_size += 1

                if batch_size >= 500:
                    product_statement.executeBatch()
                    inventory_statement.executeBatch()
                    product_attempts += batch_size
                    inventory_attempts += batch_size * len(stores)
                    batch_size = 0

            if batch_size:
                product_statement.executeBatch()
                inventory_statement.executeBatch()
                product_attempts += batch_size
                inventory_attempts += batch_size * len(stores)
            connection.commit()
        except Exception:
            connection.rollback()
            raise
        finally:
            product_statement.close()
            inventory_statement.close()
    finally:
        connection.close()

    return product_attempts, inventory_attempts


def main(argv: Optional[Sequence[str]] = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    args = parse_args(argv)
    historical_path = args.lakehouse_root / "bronze" / "historical_sales"
    if not (historical_path / "_delta_log").is_dir():
        raise FileNotFoundError(
            f"Historical Bronze data not found at {historical_path}"
        )

    spark = SparkSession.builder.appName("RetailFlowSyntheticInventorySeed").getOrCreate()
    try:
        products = (
            spark.read.format("delta")
            .load(str(historical_path))
            .select(
                trim(col("StockCode")).alias("product_id"),
                trim(col("Description")).alias("product_name"),
                expr("try_cast(Price AS DECIMAL(10, 2))").alias("price"),
            )
            .filter(
                col("product_id").isNotNull()
                & (length(col("product_id")) > 0)
                & (length(col("product_id")) <= 32)
                & col("price").isNotNull()
                & (col("price") >= 0)
            )
            .groupBy("product_id")
            .agg(
                first("product_name", ignorenulls=True).alias("product_name"),
                avg("price").cast("decimal(10, 2)").alias("price"),
            )
        )
        product_count = products.count()
        if product_count == 0:
            raise ValueError("No valid product records were found in historical Bronze.")

        product_attempts, inventory_attempts = insert_rows(spark, products)
        print(f"historical_products_found={product_count}")
        print(f"product_insert_attempts={product_attempts}")
        print(f"synthetic_inventory_insert_attempts={inventory_attempts}")
        print("inventory_origin=synthetic_deterministic_seed")
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

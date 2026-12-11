"""Publish Gold Delta tables to the PostgreSQL `analytics` serving schema.

Each table is first written to an `analytics.stage_<name>` table. A single
PostgreSQL transaction then drops the dashboard views, swaps the staged tables
into place, and recreates the views, so Superset and Grafana never observe a
half-published state and Gold schema changes (new columns) are applied.
"""

import logging
import os
from pathlib import Path
from typing import Dict, Iterable, List, Tuple

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import first, lit

from jdbc_utils import open_jdbc_connection


REQUIRED_TABLES: Tuple[str, ...] = ("sales_daily", "demand_forecasts")
OPTIONAL_TABLES: Tuple[str, ...] = (
    "demand_forecasts_by_store",
    "replenishment_risk",
)
PRODUCT_DIMENSION = "dim_product"
STAGE_PREFIX = "stage_"
# Every view this module manages; all are dropped before tables are swapped.
MANAGED_VIEWS: Tuple[str, ...] = (
    "v_sales_trend",
    "v_top_selling_products",
    "v_top_forecasts",
    "v_forecast_kpis",
    "v_model_quality",
    "v_replenishment_risk",
    "v_store_stockout_rate",
    "v_realtime_stock_alerts",
)
PRODUCT_LABEL = (
    "p.product_id || ' - ' || LEFT(COALESCE(p.product_name, 'unknown'), 32)"
)


def connection_settings() -> Tuple[str, str, str]:
    return (
        os.environ["POSTGRES_JDBC_URL"],
        os.environ["POSTGRES_USER"],
        os.environ["POSTGRES_PASSWORD"],
    )


def open_connection(spark: SparkSession):
    url, user, password = connection_settings()
    return open_jdbc_connection(spark, "org.postgresql.Driver", url, user, password)


def run_sql(spark: SparkSession, statements: Iterable[str]) -> None:
    """Run statements in one transaction; roll back everything on failure."""
    connection = open_connection(spark)
    try:
        connection.setAutoCommit(False)
        statement = connection.createStatement()
        try:
            for sql in statements:
                statement.execute(sql)
            connection.commit()
        except Exception:
            connection.rollback()
            raise
        finally:
            statement.close()
    finally:
        connection.close()


def relation_exists(spark: SparkSession, qualified_name: str) -> bool:
    connection = open_connection(spark)
    try:
        statement = connection.prepareStatement("SELECT to_regclass(?) IS NOT NULL")
        try:
            statement.setString(1, qualified_name)
            result = statement.executeQuery()
            result.next()
            return bool(result.getBoolean(1))
        finally:
            statement.close()
    finally:
        connection.close()


def write_stage_table(frame: DataFrame, table_name: str) -> None:
    url, user, password = connection_settings()
    (
        frame.write.format("jdbc")
        .option("url", url)
        .option("dbtable", f"analytics.{STAGE_PREFIX}{table_name}")
        .option("user", user)
        .option("password", password)
        .option("driver", "org.postgresql.Driver")
        .mode("overwrite")
        .save()
    )


def product_dimension(spark: SparkSession, gold_root: Path, sales: DataFrame) -> DataFrame:
    path = gold_root / PRODUCT_DIMENSION
    if path.is_dir():
        return spark.read.format("delta").load(str(path)).select(
            "product_id", "product_name"
        )
    logging.warning("Gold %s is missing; deriving it from sales_daily.", PRODUCT_DIMENSION)
    if "product_name" in sales.columns:
        return sales.groupBy("product_id").agg(
            first("product_name", ignorenulls=True).alias("product_name")
        )
    return sales.select("product_id").distinct().withColumn(
        "product_name", lit(None).cast("string")
    )


def view_statements(published: Iterable[str], realtime_available: bool) -> List[str]:
    published = set(published)
    statements = [
        """
        CREATE VIEW analytics.v_sales_trend AS
        SELECT sale_date,
               SUM(units_sold) AS units_sold,
               SUM(units_returned) AS units_returned,
               SUM(gross_revenue) AS gross_revenue,
               SUM(returned_revenue) AS returned_revenue,
               SUM(invoice_count) AS invoice_count
        FROM analytics.sales_daily
        GROUP BY sale_date
        """,
        f"""
        CREATE VIEW analytics.v_top_selling_products AS
        SELECT top.product_id,
               p.product_name,
               {PRODUCT_LABEL} AS product_label,
               top.units_sold,
               top.gross_revenue
        FROM (
            SELECT product_id,
                   SUM(units_sold) AS units_sold,
                   SUM(gross_revenue) AS gross_revenue
            FROM analytics.sales_daily
            GROUP BY product_id
            ORDER BY units_sold DESC, product_id
            LIMIT 10
        ) AS top
        LEFT JOIN analytics.dim_product AS p USING (product_id)
        ORDER BY top.units_sold DESC, top.product_id
        """,
        f"""
        CREATE VIEW analytics.v_top_forecasts AS
        SELECT top.product_id,
               p.product_name,
               {PRODUCT_LABEL} AS product_label,
               top.forecast_units_7d,
               top.predicted_revenue_7d,
               top.model_name,
               top.model_rmse,
               top.model_mae,
               top.forecast_start_date,
               top.forecast_end_date
        FROM (
            SELECT product_id,
                   SUM(forecast_units_7d) AS forecast_units_7d,
                   SUM(predicted_revenue_7d) AS predicted_revenue_7d,
                   MIN(model_name) AS model_name,
                   MIN(model_rmse) AS model_rmse,
                   MIN(model_mae) AS model_mae,
                   MIN(forecast_start_date) AS forecast_start_date,
                   MIN(forecast_end_date) AS forecast_end_date
            FROM analytics.demand_forecasts
            GROUP BY product_id
            ORDER BY forecast_units_7d DESC, product_id
            LIMIT 10
        ) AS top
        LEFT JOIN analytics.dim_product AS p USING (product_id)
        ORDER BY top.forecast_units_7d DESC, top.product_id
        """,
        """
        CREATE VIEW analytics.v_forecast_kpis AS
        SELECT SUM(forecast_units_7d) AS forecast_units_7d,
               SUM(predicted_revenue_7d) AS predicted_revenue_7d,
               COUNT(*) AS forecasted_product_count,
               MIN(forecast_start_date) AS forecast_start_date,
               MAX(forecast_end_date) AS forecast_end_date,
               MIN(model_rmse) AS model_rmse,
               MIN(model_mae) AS model_mae
        FROM analytics.demand_forecasts
        """,
        """
        CREATE VIEW analytics.v_model_quality AS
        SELECT model_name,
               MIN(model_rmse) AS rmse,
               MIN(model_mae) AS mae,
               MAX(trained_through) AS trained_through
        FROM analytics.demand_forecasts
        GROUP BY model_name
        """,
    ]
    if "replenishment_risk" in published:
        statements.append(
            """
            CREATE VIEW analytics.v_replenishment_risk AS
            SELECT r.product_id,
                   p.product_name,
                   r.store_id,
                   r.stock_quantity,
                   r.forecast_units_7d,
                   r.predicted_shortage_units,
                   r.days_of_cover,
                   r.alert_level,
                   r.stockout_risk,
                   r.store_allocation_method,
                   r.updated_at
            FROM analytics.replenishment_risk AS r
            LEFT JOIN analytics.dim_product AS p USING (product_id)
            """
        )
    if "demand_forecasts_by_store" in published:
        statements.append(
            """
            CREATE VIEW analytics.v_store_stockout_rate AS
            SELECT store_id,
                   COUNT(*) AS forecasted_product_count,
                   SUM(CASE WHEN stockout_risk THEN 1 ELSE 0 END)
                       AS at_risk_product_count,
                   SUM(CASE WHEN stockout_risk THEN 1 ELSE 0 END)::NUMERIC
                       / NULLIF(COUNT(*), 0) AS stockout_rate,
                   SUM(predicted_shortage_units) AS predicted_shortage_units,
                   STRING_AGG(DISTINCT store_allocation_method, ',')
                       AS allocation_methods,
                   BOOL_OR(
                       store_allocation_method = 'synthetic_equal_split_no_sales'
                   ) AS has_equal_split_allocations,
                   MAX(trained_through) AS trained_through
            FROM analytics.demand_forecasts_by_store
            GROUP BY store_id
            """
        )
    if realtime_available:
        statements.append(
            """
            CREATE VIEW analytics.v_realtime_stock_alerts AS
            SELECT s.product_id,
                   p.product_name,
                   s.store_id,
                   s.stock_quantity,
                   s.forecast_units_7d,
                   s.predicted_shortage_units,
                   s.days_of_cover,
                   s.alert_level,
                   s.stock_updated_at,
                   s.processed_at
            FROM analytics.realtime_stock_status AS s
            LEFT JOIN analytics.dim_product AS p USING (product_id)
            """
        )
    return statements


def swap_statements(published: Iterable[str], retired: Iterable[str]) -> List[str]:
    statements = [f"DROP VIEW IF EXISTS analytics.{view}" for view in MANAGED_VIEWS]
    for table_name in published:
        statements.append(f"DROP TABLE IF EXISTS analytics.{table_name}")
        statements.append(
            f"ALTER TABLE analytics.{STAGE_PREFIX}{table_name} RENAME TO {table_name}"
        )
    for table_name in retired:
        statements.append(f"DROP TABLE IF EXISTS analytics.{table_name}")
    return statements


def publish(root: Path, spark: SparkSession) -> Dict[str, int]:
    gold_root = root / "gold"
    frames: Dict[str, DataFrame] = {}
    for table_name in REQUIRED_TABLES:
        table_path = gold_root / table_name
        if not table_path.is_dir():
            raise FileNotFoundError(f"Required Gold table is missing: {table_path}")
        frames[table_name] = spark.read.format("delta").load(str(table_path))

    retired = []
    for table_name in OPTIONAL_TABLES:
        table_path = gold_root / table_name
        if table_path.is_dir():
            frames[table_name] = spark.read.format("delta").load(str(table_path))
        else:
            logging.warning("Optional Gold table is not available: %s", table_path)
            retired.append(table_name)
    frames[PRODUCT_DIMENSION] = product_dimension(
        spark, gold_root, frames["sales_daily"]
    )

    run_sql(spark, ("CREATE SCHEMA IF NOT EXISTS analytics",))
    counts = {}
    for table_name, frame in frames.items():
        write_stage_table(frame, table_name)
        counts[table_name] = frame.count()
        logging.info("Staged analytics.%s rows=%s", table_name, counts[table_name])

    realtime_available = relation_exists(spark, "analytics.realtime_stock_status")
    run_sql(
        spark,
        swap_statements(frames.keys(), retired)
        + view_statements(frames.keys(), realtime_available),
    )
    for table_name, row_count in counts.items():
        print(f"published_analytics.{table_name}_rows={row_count}")
    print(f"realtime_alert_view={'created' if realtime_available else 'skipped'}")
    return counts


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    spark = SparkSession.builder.appName("RetailFlowSupersetPublisher").getOrCreate()
    try:
        publish(Path("/opt/spark/work/lakehouse"), spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

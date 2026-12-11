import os
import tempfile
import unittest
from datetime import date, datetime
from pathlib import Path

from pyspark.sql import SparkSession

from jdbc_utils import open_jdbc_connection
from publish_dashboard import publish


@unittest.skipUnless(
    all(
        os.environ.get(name)
        for name in (
            "POSTGRES_JDBC_URL",
            "POSTGRES_USER",
            "POSTGRES_PASSWORD",
        )
    ),
    "Set PostgreSQL JDBC environment variables to run the integration test.",
)
class DashboardPublicationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("RetailFlowDashboardPublicationTests")
            .config("spark.ui.enabled", "false")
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
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_publishes_kpis_and_stockout_views(self):
        with tempfile.TemporaryDirectory(prefix="retailflow-dashboard-test-") as directory:
            root = Path(directory)
            gold = root / "gold"
            gold.mkdir()

            sales = self.spark.createDataFrame(
                [
                    (date(2026, 1, 1), "SKU-1", 9, 0, 90.0, 0.0, 2),
                    (date(2026, 1, 1), "SKU-2", 2, 0, 20.0, 0.0, 1),
                ],
                [
                    "sale_date",
                    "product_id",
                    "units_sold",
                    "units_returned",
                    "gross_revenue",
                    "returned_revenue",
                    "invoice_count",
                ],
            )
            forecasts = self.spark.createDataFrame(
                [
                    (
                        "SKU-1",
                        date(2026, 1, 2),
                        date(2026, 1, 8),
                        10,
                        100.0,
                        "linear_regression",
                        2.0,
                        1.0,
                        date(2026, 1, 1),
                    ),
                    (
                        "SKU-2",
                        date(2026, 1, 2),
                        date(2026, 1, 8),
                        3,
                        30.0,
                        "linear_regression",
                        2.0,
                        1.0,
                        date(2026, 1, 1),
                    ),
                ],
                [
                    "product_id",
                    "forecast_start_date",
                    "forecast_end_date",
                    "forecast_units_7d",
                    "predicted_revenue_7d",
                    "model_name",
                    "model_rmse",
                    "model_mae",
                    "trained_through",
                ],
            )
            risk = self.spark.createDataFrame(
                [
                    (
                        "SKU-1",
                        "STORE_01",
                        5,
                        10,
                        5,
                        True,
                        3.5,
                        "WARNING",
                        datetime(2026, 1, 1),
                        "synthetic_sales_share_28d",
                        date(2026, 1, 1),
                    ),
                    (
                        "SKU-2",
                        "STORE_01",
                        5,
                        3,
                        0,
                        False,
                        11.7,
                        "OK",
                        datetime(2026, 1, 1),
                        "synthetic_equal_split_no_sales",
                        date(2026, 1, 1),
                    ),
                ],
                [
                    "product_id",
                    "store_id",
                    "stock_quantity",
                    "forecast_units_7d",
                    "predicted_shortage_units",
                    "stockout_risk",
                    "days_of_cover",
                    "alert_level",
                    "updated_at",
                    "store_allocation_method",
                    "trained_through",
                ],
            )
            products = self.spark.createDataFrame(
                [("SKU-1", "RED MUG"), ("SKU-2", "BLUE MUG")],
                ["product_id", "product_name"],
            )
            for name, frame in (
                ("sales_daily", sales),
                ("demand_forecasts", forecasts),
                ("demand_forecasts_by_store", risk),
                ("replenishment_risk", risk),
                ("dim_product", products),
            ):
                frame.write.format("delta").mode("overwrite").save(
                    str(gold / name)
                )

            # Publishing twice exercises the staged swap over existing
            # tables and views (the old TRUNCATE path broke on new columns).
            publish(root, self.spark)
            publish(root, self.spark)
            connection = open_jdbc_connection(
                self.spark,
                "org.postgresql.Driver",
                os.environ["POSTGRES_JDBC_URL"],
                os.environ["POSTGRES_USER"],
                os.environ["POSTGRES_PASSWORD"],
            )
            try:
                statement = connection.createStatement()
                try:
                    result = statement.executeQuery(
                        """
                        SELECT
                            (SELECT COUNT(*) FROM analytics.v_top_selling_products)
                                AS top_sellers,
                            (SELECT COUNT(*) FROM analytics.v_top_forecasts)
                                AS top_forecasts,
                            (SELECT stockout_rate
                             FROM analytics.v_store_stockout_rate
                             WHERE store_id = 'STORE_01') AS stockout_rate,
                            (SELECT alert_level || ':' || product_name
                             FROM analytics.v_replenishment_risk
                             WHERE product_id = 'SKU-1') AS risk_label,
                            (SELECT product_label
                             FROM analytics.v_top_forecasts
                             WHERE product_id = 'SKU-1') AS forecast_label
                        """
                    )
                    self.assertTrue(result.next())
                    self.assertEqual(result.getInt("top_sellers"), 2)
                    self.assertEqual(result.getInt("top_forecasts"), 2)
                    self.assertAlmostEqual(result.getDouble("stockout_rate"), 0.5)
                    self.assertEqual(result.getString("risk_label"), "WARNING:RED MUG")
                    self.assertEqual(
                        result.getString("forecast_label"), "SKU-1 - RED MUG"
                    )
                finally:
                    statement.close()
            finally:
                connection.close()


if __name__ == "__main__":
    unittest.main()

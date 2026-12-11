import unittest
from datetime import date, datetime

from pyspark.sql import SparkSession

from build_gold_ml import allocate_store_forecasts


class StoreForecastAllocationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("RetailFlowStoreForecastTests")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def inventory(self, stock_by_store):
        rows = [
            ("SKU-1", store_id, quantity, datetime(2026, 1, 1))
            for store_id, quantity in stock_by_store
        ]
        return self.spark.createDataFrame(
            rows, ["product_id", "store_id", "stock_quantity", "updated_at"]
        )

    def predictions(self, units, revenue):
        return self.spark.createDataFrame(
            [
                (
                    "SKU-1",
                    date(2026, 1, 2),
                    date(2026, 1, 8),
                    units,
                    revenue,
                    "linear_regression",
                    2.0,
                    1.0,
                    date(2026, 1, 1),
                )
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

    def test_recent_store_shares_allocate_units_and_revenue(self):
        events = self.spark.createDataFrame(
            [
                ("SKU-1", "STORE_01", 9, datetime(2026, 1, 1, 12)),
                ("SKU-1", "STORE_02", 1, datetime(2026, 1, 1, 12)),
            ],
            ["product_id", "store_id", "quantity", "event_timestamp"],
        )
        result = allocate_store_forecasts(
            self.predictions(10, 100.0),
            self.inventory(
                [("STORE_01", 8), ("STORE_02", 2), ("STORE_03", 0)]
            ),
            events,
        )
        rows = {
            row.store_id: row
            for row in result.select(
                "store_id",
                "forecast_units_7d",
                "predicted_revenue_7d",
                "stockout_risk",
                "store_allocation_method",
            ).collect()
        }

        self.assertEqual(
            {store: row.forecast_units_7d for store, row in rows.items()},
            {"STORE_01": 9, "STORE_02": 1, "STORE_03": 0},
        )
        self.assertAlmostEqual(
            sum(row.predicted_revenue_7d for row in rows.values()), 100.0
        )
        self.assertTrue(rows["STORE_01"].stockout_risk)
        self.assertFalse(rows["STORE_02"].stockout_risk)
        self.assertTrue(
            all(
                row.store_allocation_method == "synthetic_sales_share_28d"
                for row in rows.values()
            )
        )

    def test_products_without_store_sales_use_equal_split_and_preserve_units(self):
        result = allocate_store_forecasts(
            self.predictions(11, 110.0),
            self.inventory(
                [("STORE_01", 0), ("STORE_02", 100), ("STORE_03", 100)]
            ),
            None,
        )
        rows = result.select(
            "store_id", "forecast_units_7d", "store_allocation_method"
        ).collect()

        self.assertEqual(
            {row.store_id: row.forecast_units_7d for row in rows},
            {"STORE_01": 4, "STORE_02": 4, "STORE_03": 3},
        )
        self.assertEqual(
            sum(row.forecast_units_7d for row in rows), 11
        )
        self.assertTrue(
            all(
                row.store_allocation_method == "synthetic_equal_split_no_sales"
                for row in rows
            )
        )


if __name__ == "__main__":
    unittest.main()

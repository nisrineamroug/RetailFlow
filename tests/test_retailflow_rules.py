import unittest

from pyspark.sql import SparkSession

from retailflow_rules import (
    ALERT_CRITICAL,
    ALERT_NO_FORECAST,
    ALERT_OK,
    ALERT_OUT_OF_STOCK,
    ALERT_WARNING,
    apply_stock_risk_rules,
)


class StockRiskRuleTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("RetailFlowRuleTests")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def scored(self):
        frame = self.spark.createDataFrame(
            [
                ("empty_with_demand", 0, 5),
                ("no_forecast", 10, None),
                ("one_day_cover", 1, 7),
                ("five_days_cover", 5, 7),
                ("exact_cover", 7, 7),
                ("no_demand", 10, 0),
            ],
            "case string, stock_quantity int, forecast_units_7d long",
        )
        return {row.case: row for row in apply_stock_risk_rules(frame).collect()}

    def test_alert_levels_follow_days_of_cover(self):
        rows = self.scored()
        self.assertEqual(rows["empty_with_demand"].alert_level, ALERT_OUT_OF_STOCK)
        self.assertEqual(rows["no_forecast"].alert_level, ALERT_NO_FORECAST)
        self.assertEqual(rows["one_day_cover"].alert_level, ALERT_CRITICAL)
        self.assertEqual(rows["five_days_cover"].alert_level, ALERT_WARNING)
        self.assertEqual(rows["exact_cover"].alert_level, ALERT_OK)
        self.assertEqual(rows["no_demand"].alert_level, ALERT_OK)

    def test_shortage_risk_and_cover_are_consistent(self):
        rows = self.scored()
        self.assertEqual(rows["empty_with_demand"].predicted_shortage_units, 5)
        self.assertTrue(rows["empty_with_demand"].stockout_risk)
        self.assertAlmostEqual(rows["one_day_cover"].days_of_cover, 1.0)
        self.assertAlmostEqual(rows["five_days_cover"].days_of_cover, 5.0)
        self.assertEqual(rows["exact_cover"].predicted_shortage_units, 0)
        self.assertFalse(rows["exact_cover"].stockout_risk)
        self.assertIsNone(rows["no_demand"].days_of_cover)
        self.assertEqual(rows["no_forecast"].predicted_shortage_units, 0)

    def test_horizon_can_come_from_a_column(self):
        frame = self.spark.createDataFrame(
            [(3, 14, 14)],
            "stock_quantity int, forecast_units_7d long, horizon int",
        )
        from pyspark.sql.functions import col

        row = apply_stock_risk_rules(frame, horizon_days=col("horizon")).first()
        # 14 units over 14 days = 1/day; 3 units cover 3 days -> WARNING.
        self.assertAlmostEqual(row.days_of_cover, 3.0)
        self.assertEqual(row.alert_level, ALERT_WARNING)


if __name__ == "__main__":
    unittest.main()

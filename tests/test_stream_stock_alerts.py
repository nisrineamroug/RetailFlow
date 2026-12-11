import json
import unittest
from datetime import date

from pyspark.sql import SparkSession

from stream_stock_alerts import STATUS_COLUMNS, parse_changes, score, upsert_sql


def cdc_event(op, product_id, store_id, stock=None, updated_at=None):
    record = {
        "product_id": product_id,
        "store_id": store_id,
        "stock_quantity": stock,
        "updated_at": updated_at,
    }
    return json.dumps(
        {
            "payload": {
                "before": record if op == "d" else None,
                "after": None if op == "d" else record,
                "op": op,
                "ts_ms": 1765195200000,
            }
        }
    )


class SpeedLayerTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("RetailFlowSpeedLayerTests")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def kafka_batch(self, events):
        return self.spark.createDataFrame(
            [
                (bytearray(value.encode("utf-8")), 0, offset)
                for offset, value in enumerate(events)
            ],
            "value binary, partition int, offset long",
        )

    def test_latest_change_per_product_store_wins(self):
        batch = self.kafka_batch(
            [
                cdc_event("r", "SKU-1", "STORE_01", 10, "2026-12-08T10:00:00Z"),
                cdc_event("u", "SKU-1", "STORE_01", 4, "2026-12-08T10:05:00Z"),
                cdc_event("c", "SKU-2", "STORE_01", 3, "2026-12-08T10:01:00Z"),
                cdc_event("d", "SKU-2", "STORE_01"),
                "not json",
            ]
        )
        rows = {
            (row.product_id, row.store_id): row
            for row in parse_changes(batch).collect()
        }
        self.assertEqual(set(rows), {("SKU-1", "STORE_01"), ("SKU-2", "STORE_01")})
        self.assertEqual(rows[("SKU-1", "STORE_01")].stock_quantity, 4)
        self.assertEqual(rows[("SKU-1", "STORE_01")].kafka_offset, 1)
        self.assertEqual(rows[("SKU-2", "STORE_01")].cdc_operation, "d")

    def test_score_merges_live_stock_with_batch_forecast(self):
        batch = self.kafka_batch(
            [
                cdc_event("u", "SKU-1", "STORE_01", 1, "2026-12-08T10:00:00Z"),
                cdc_event("u", "SKU-9", "STORE_02", 50, "2026-12-08T10:00:00Z"),
            ]
        )
        forecasts = self.spark.createDataFrame(
            [("SKU-1", "STORE_01", 7, date(2026, 12, 15), 7, "random_forest", "synthetic_sales_share_28d")],
            "product_id string, store_id string, forecast_units_7d long, "
            "forecast_end_date date, forecast_horizon_days int, forecast_model string, "
            "store_allocation_method string",
        )
        scored = {row.product_id: row for row in score(parse_changes(batch), forecasts).collect()}
        self.assertEqual(tuple(score(parse_changes(batch), forecasts).columns), STATUS_COLUMNS)
        self.assertEqual(scored["SKU-1"].alert_level, "CRITICAL")
        self.assertEqual(scored["SKU-1"].predicted_shortage_units, 6)
        self.assertEqual(scored["SKU-9"].alert_level, "NO_FORECAST")

    def test_score_without_any_forecast_table(self):
        batch = self.kafka_batch(
            [cdc_event("r", "SKU-1", "STORE_01", 0, "2026-12-08T10:00:00Z")]
        )
        row = score(parse_changes(batch), None).first()
        self.assertEqual(row.alert_level, "OUT_OF_STOCK")

    def test_upsert_logs_only_actionable_transitions(self):
        sql = upsert_sql()
        self.assertIn("ON CONFLICT (product_id, store_id) DO UPDATE", sql)
        self.assertIn("IS DISTINCT FROM previous.alert_level", sql)
        self.assertIn("'OUT_OF_STOCK', 'CRITICAL', 'WARNING'", sql)
        self.assertEqual(sql.count("%s"), 1)


if __name__ == "__main__":
    unittest.main()

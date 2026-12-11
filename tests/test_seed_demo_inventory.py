import os
import unittest
from decimal import Decimal

from pyspark.sql import SparkSession

from seed_demo_inventory import insert_rows
from jdbc_utils import open_jdbc_connection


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
class DemoInventoryJdbcTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("RetailFlowInventoryJdbcTests")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_seed_inserts_matching_products_once_and_three_store_rows(self):
        products = self.spark.createDataFrame(
            [("TEST-SEED-SKU", "Test product", Decimal("12.34"))],
            ["product_id", "product_name", "price"],
        )

        self.assertEqual(insert_rows(self.spark, products), (1, 3))
        self.assertEqual(insert_rows(self.spark, products), (1, 3))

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
                        (SELECT COUNT(*) FROM products
                         WHERE product_id = 'TEST-SEED-SKU') AS product_count,
                        (SELECT COUNT(*) FROM inventory
                         WHERE product_id = 'TEST-SEED-SKU') AS inventory_count
                    """
                )
                self.assertTrue(result.next())
                self.assertEqual(result.getInt("product_count"), 1)
                self.assertEqual(result.getInt("inventory_count"), 3)
            finally:
                statement.close()
        finally:
            connection.close()


if __name__ == "__main__":
    unittest.main()

import argparse
import json
import logging
from decimal import Decimal
from pathlib import Path
from typing import Dict, List, Optional, Sequence, Tuple

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import (
    BooleanType,
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


Expectation = Tuple[str, Dict]


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Validate Silver Delta datasets with Great Expectations."
    )
    parser.add_argument(
        "--lakehouse-root",
        type=Path,
        default=Path("/opt/spark/work/lakehouse"),
    )
    return parser.parse_args(argv)


def quality_rules() -> Dict[str, List[Expectation]]:
    historical_columns = [
        "invoice_id",
        "product_id",
        "product_name",
        "quantity",
        "unit_price",
        "invoice_timestamp",
        "country",
        "transaction_type",
        "quantity_outlier",
        "source_record_id",
        "source_system",
    ]
    historical_required = [
        "invoice_id",
        "product_id",
        "quantity",
        "unit_price",
        "invoice_timestamp",
        "country",
        "source_record_id",
    ]
    realtime_columns = [
        "transaction_id",
        "product_id",
        "product_name",
        "quantity",
        "unit_price",
        "event_timestamp",
        "store_id",
        "source_system",
        "reference_dataset",
        "synthetic_fields",
        "quantity_outlier",
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
    ]
    cdc_inventory_columns = [
        "product_id",
        "store_id",
        "stock_quantity",
        "updated_at",
        "operation",
        "snapshot",
        "source_database",
        "source_schema",
        "source_table",
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        "source_record_id",
    ]
    cdc_product_columns = [
        "product_id",
        "product_name",
        "price",
        "operation",
        "snapshot",
        "source_database",
        "source_schema",
        "source_table",
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        "source_record_id",
    ]

    return {
        "historical_sales": [
            ("expect_table_columns_to_match_ordered_list", {"column_list": historical_columns}),
            ("expect_column_values_to_be_of_type", {"column": "invoice_id", "type_": "StringType"}),
            ("expect_column_values_to_be_of_type", {"column": "product_id", "type_": "StringType"}),
            ("expect_column_values_to_be_of_type", {"column": "quantity", "type_": "IntegerType"}),
            ("expect_column_values_to_be_of_type", {"column": "unit_price", "type_": "DecimalType"}),
            ("expect_column_values_to_be_of_type", {"column": "invoice_timestamp", "type_": "TimestampType"}),
            ("expect_column_values_to_be_of_type", {"column": "quantity_outlier", "type_": "BooleanType"}),
            *[
                ("expect_column_values_to_not_be_null", {"column": column})
                for column in historical_required
            ],
            ("expect_column_values_to_be_between", {"column": "quantity", "min_value": -100, "max_value": 100, "mostly": 0.98}),
            ("expect_column_values_to_be_between", {"column": "unit_price", "min_value": 0}),
            ("expect_column_values_to_be_unique", {"column": "source_record_id"}),
        ],
        "realtime_sales": [
            ("expect_table_columns_to_match_ordered_list", {"column_list": realtime_columns}),
            ("expect_column_values_to_be_of_type", {"column": "transaction_id", "type_": "StringType"}),
            ("expect_column_values_to_be_of_type", {"column": "quantity", "type_": "IntegerType"}),
            ("expect_column_values_to_be_of_type", {"column": "unit_price", "type_": "DecimalType"}),
            ("expect_column_values_to_be_of_type", {"column": "event_timestamp", "type_": "TimestampType"}),
            ("expect_column_values_to_be_of_type", {"column": "quantity_outlier", "type_": "BooleanType"}),
            *[
                ("expect_column_values_to_not_be_null", {"column": column})
                for column in (
                    "transaction_id",
                    "product_id",
                    "quantity",
                    "unit_price",
                    "event_timestamp",
                    "store_id",
                )
            ],
            ("expect_column_values_to_be_between", {"column": "quantity", "min_value": 1}),
            ("expect_column_values_to_be_between", {"column": "unit_price", "min_value": 0}),
            ("expect_column_values_to_match_regex", {"column": "store_id", "regex": r"^STORE_[0-9]{2}$"}),
            ("expect_column_values_to_be_unique", {"column": "transaction_id"}),
        ],
        "inventory_changes": [
            ("expect_table_columns_to_match_ordered_list", {"column_list": cdc_inventory_columns}),
            ("expect_column_values_to_be_of_type", {"column": "stock_quantity", "type_": "IntegerType"}),
            ("expect_column_values_to_be_of_type", {"column": "updated_at", "type_": "TimestampType"}),
            *[
                ("expect_column_values_to_not_be_null", {"column": column})
                for column in ("product_id", "store_id", "stock_quantity", "updated_at")
            ],
            ("expect_column_values_to_be_between", {"column": "stock_quantity", "min_value": 0}),
            ("expect_column_values_to_be_unique", {"column": "source_record_id"}),
        ],
        "product_changes": [
            ("expect_table_columns_to_match_ordered_list", {"column_list": cdc_product_columns}),
            ("expect_column_values_to_be_of_type", {"column": "price", "type_": "DecimalType"}),
            *[
                ("expect_column_values_to_not_be_null", {"column": column})
                for column in ("product_id", "product_name", "price")
            ],
            ("expect_column_values_to_be_between", {"column": "price", "min_value": 0}),
            ("expect_column_values_to_be_unique", {"column": "source_record_id"}),
        ],
    }


def run_expectations(
    frame: DataFrame,
    expectations: List[Expectation],
):
    try:
        from great_expectations.dataset import SparkDFDataset
    except ImportError as error:
        raise RuntimeError(
            "Great Expectations is not installed. Install it with "
            "`python -m pip install -r requirements-quality.txt`."
        ) from error

    dataset = SparkDFDataset(frame, persist=True)
    try:
        for expectation_name, arguments in expectations:
            getattr(dataset, expectation_name)(**arguments)
        return dataset.validate(result_format="SUMMARY")
    finally:
        dataset.spark_df.unpersist(blocking=True)


def result_payload(result) -> Dict:
    return result.to_json_dict()


def verify_example_results(spark: SparkSession, report_dir: Path) -> None:
    demo_schema = StructType(
        [
            StructField("product_id", StringType(), True),
            StructField("quantity", IntegerType(), True),
            StructField("unit_price", DecimalType(10, 2), True),
        ]
    )
    demo_expectations = [
        ("expect_column_values_to_not_be_null", {"column": "product_id"}),
        ("expect_column_values_to_be_between", {"column": "quantity", "min_value": 1, "max_value": 100}),
        ("expect_column_values_to_be_between", {"column": "unit_price", "min_value": 0}),
    ]
    valid_rows = [
        ("P001", 2, Decimal("12.50")),
        ("P002", 1, Decimal("8.00")),
    ]
    invalid_rows = [
        ("P001", 2, Decimal("12.50")),
        (None, -1, Decimal("-3.00")),
    ]
    for name, rows, expected_success in (
        ("demo_valid", valid_rows, True),
        ("demo_invalid", invalid_rows, False),
    ):
        frame = spark.createDataFrame(rows, schema=demo_schema)
        result = run_expectations(frame, demo_expectations)
        report_path = report_dir / f"{name}.json"
        report_path.write_text(
            json.dumps(result_payload(result), indent=2, default=str),
            encoding="utf-8",
        )
        print(f"{name}_success={result.success}")
        if result.success is not expected_success:
            raise RuntimeError(
                f"{name} validation result was {result.success}; "
                f"expected {expected_success}"
            )


def main(argv: Optional[Sequence[str]] = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    args = parse_args(argv)
    root = args.lakehouse_root
    report_dir = root / "reports" / "great_expectations"
    report_dir.mkdir(parents=True, exist_ok=True)

    spark = (
        SparkSession.builder.appName("RetailFlowGreatExpectations")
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
    try:
        verify_example_results(spark, report_dir)
        reports = {}
        failures = []
        for dataset_name, expectations in quality_rules().items():
            path = root / "silver" / dataset_name
            if not path.exists():
                raise FileNotFoundError(
                    f"Silver dataset is missing: {path}. Run transform_silver.py first."
                )
            frame = spark.read.format("delta").load(str(path))
            result = run_expectations(frame, expectations)
            reports[dataset_name] = result_payload(result)
            print(
                f"{dataset_name}_quality_success={result.success}, "
                f"evaluated_expectations={len(result.results)}"
            )
            if not result.success:
                failures.append(dataset_name)

        report_path = report_dir / "silver_validation.json"
        report_path.write_text(
            json.dumps(reports, indent=2, default=str),
            encoding="utf-8",
        )
        print(f"validation_report={report_path}")
        if failures:
            raise RuntimeError(
                "Great Expectations validation failed for: "
                + ", ".join(failures)
            )
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

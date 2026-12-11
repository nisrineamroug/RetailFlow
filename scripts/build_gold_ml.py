import argparse
import logging
import os
from datetime import timedelta
from pathlib import Path
from typing import Optional, Sequence, Tuple

import mlflow
import mlflow.spark
from pyspark.ml import Pipeline
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.ml.regression import LinearRegression, RandomForestRegressor
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.storagelevel import StorageLevel
from pyspark.sql.functions import (
    abs as spark_abs,
    avg,
    coalesce,
    col,
    count,
    countDistinct,
    date_add,
    date_sub,
    datediff,
    dayofmonth,
    dayofweek,
    dayofyear,
    explode,
    first,
    floor,
    greatest,
    lag,
    lit,
    month,
    min as spark_min,
    max as spark_max,
    round as spark_round,
    row_number,
    sequence,
    sum as spark_sum,
    to_date,
    when,
    year,
)

from retailflow_rules import apply_stock_risk_rules


FEATURE_COLUMNS = (
    "product_vector",
    "lag_1",
    "lag_7",
    "lag_14",
    "lag_28",
    "rolling_mean_7",
    "rolling_mean_28",
    "rolling_sum_7",
    "avg_unit_price_28d",
    "day_of_week",
    "day_of_month",
    "day_of_year",
    "month",
)


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Build RetailFlow Gold analytics and train 7-day demand models."
    )
    parser.add_argument(
        "--lakehouse-root",
        type=Path,
        default=Path("/opt/spark/work/lakehouse"),
    )
    parser.add_argument(
        "--tracking-uri",
        default=os.environ.get(
            "MLFLOW_TRACKING_URI",
            "file:/opt/spark/work/lakehouse/mlruns",
        ),
    )
    parser.add_argument(
        "--experiment-name",
        default="RetailFlow-Demand-Forecast",
    )
    parser.add_argument("--horizon-days", type=int, default=7)
    parser.add_argument("--test-days", type=int, default=56)
    parser.add_argument(
        "--training-fraction",
        type=float,
        default=0.01,
        help="Reproducible fraction of training rows used to fit each model.",
    )
    return parser.parse_args(argv)


def write_delta(frame: DataFrame, path: Path) -> int:
    (
        frame.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(str(path))
    )
    return frame.sparkSession.read.format("delta").load(str(path)).count()


def require_columns(frame: DataFrame, required: Sequence[str], table_name: str) -> None:
    missing = sorted(set(required) - set(frame.columns))
    if missing:
        raise ValueError(f"{table_name} is missing required columns: {missing}")


def build_gold_cube(spark: SparkSession, root: Path) -> DataFrame:
    silver_path = root / "silver" / "historical_sales"
    if not silver_path.is_dir():
        raise FileNotFoundError(
            f"Silver historical sales not found at {silver_path}; "
            "run ingest_historical.py and transform_silver.py first."
        )

    sales = spark.read.format("delta").load(str(silver_path))
    require_columns(
        sales,
        (
            "invoice_id",
            "product_id",
            "product_name",
            "quantity",
            "unit_price",
            "invoice_timestamp",
            "country",
            "transaction_type",
        ),
        "silver/historical_sales",
    )
    dated_sales = sales.withColumn("sale_date", to_date(col("invoice_timestamp")))
    dated_sales = dated_sales.withColumn(
        "country",
        coalesce(col("country"), lit("UNKNOWN")),
    )

    cube = (
        dated_sales.groupBy("sale_date", "product_id", "product_name", "country")
        .agg(
            spark_sum(
                when(
                    (col("transaction_type") == "sale") & (col("quantity") > 0),
                    col("quantity"),
                ).otherwise(0)
            ).alias("units_sold"),
            spark_sum(
                when(
                    col("transaction_type") == "return",
                    spark_abs(col("quantity")),
                ).otherwise(0)
            ).alias("units_returned"),
            spark_sum(
                when(
                    (col("transaction_type") == "sale") & (col("quantity") > 0),
                    col("quantity") * col("unit_price"),
                ).otherwise(0)
            ).alias("gross_revenue"),
            spark_sum(
                when(
                    col("transaction_type") == "return",
                    spark_abs(col("quantity")) * col("unit_price"),
                ).otherwise(0)
            ).alias("returned_revenue"),
            countDistinct(
                when(col("transaction_type") == "sale", col("invoice_id"))
            ).alias("invoice_count"),
            count(when(col("transaction_type") == "sale", lit(1))).alias(
                "sale_line_count"
            ),
            count(when(col("transaction_type") == "return", lit(1))).alias(
                "return_line_count"
            ),
        )
        .withColumn("year", year(col("sale_date")))
        .withColumn("month", month(col("sale_date")))
        .withColumn("day_of_week", dayofweek(col("sale_date")))
    )
    gold_root = root / "gold"
    daily_path = gold_root / "sales_daily"
    daily_count = write_delta(cube, daily_path)
    write_delta(
        cube.select("sale_date", "year", "month", "day_of_week")
        .distinct()
        .orderBy("sale_date"),
        gold_root / "dim_date",
    )
    write_delta(
        cube.groupBy("product_id")
        .agg(first("product_name", ignorenulls=True).alias("product_name")),
        gold_root / "dim_product",
    )
    write_delta(
        cube.select("country").distinct(),
        gold_root / "dim_country",
    )
    logging.info("Gold sales_daily rows=%s path=%s", daily_count, daily_path)
    return cube


def create_demand_features(
    cube: DataFrame, horizon_days: int
) -> Tuple[DataFrame, DataFrame, object]:
    daily = (
        cube.groupBy("product_id", "sale_date")
        .agg(
            spark_sum("units_sold").alias("units_sold"),
            spark_sum("gross_revenue").alias("gross_revenue"),
        )
        .persist()
    )
    model_features = None
    completed = False
    try:
        max_date = daily.agg({"sale_date": "max"}).first()[0]
        if max_date is None:
            raise ValueError("Gold sales cube contains no dated records.")

        product_bounds = daily.groupBy("product_id").agg(
            spark_min("sale_date").alias("first_sale_date")
        )
        calendar = product_bounds.select(
            "product_id",
            explode(sequence(col("first_sale_date"), lit(max_date))).alias("sale_date"),
        )
        panel = (
            calendar.join(daily, ["product_id", "sale_date"], "left")
            .fillna({"units_sold": 0, "gross_revenue": 0})
        )

        history = Window.partitionBy("product_id").orderBy("sale_date")
        prior_7 = history.rowsBetween(-7, -1)
        prior_28 = history.rowsBetween(-28, -1)
        price_28 = history.rowsBetween(-27, 0)
        future = history.rowsBetween(1, horizon_days)
        features = (
            panel.withColumn("lag_1", lag("units_sold", 1).over(history))
            .withColumn("lag_7", lag("units_sold", 7).over(history))
            .withColumn("lag_14", lag("units_sold", 14).over(history))
            .withColumn("lag_28", lag("units_sold", 28).over(history))
            .withColumn("rolling_mean_7", avg("units_sold").over(prior_7))
            .withColumn("rolling_mean_28", avg("units_sold").over(prior_28))
            .withColumn("rolling_sum_7", spark_sum("units_sold").over(prior_7))
            .withColumn(
                "avg_unit_price_28d",
                spark_sum("gross_revenue").over(price_28)
                / greatest(spark_sum("units_sold").over(price_28), lit(1)),
            )
            .withColumn(
                "label_7d", spark_sum("units_sold").over(future).cast("double")
            )
            .withColumn("future_day_count", count("units_sold").over(future))
            .withColumn("day_of_week", dayofweek("sale_date").cast("double"))
            .withColumn("day_of_month", dayofmonth("sale_date").cast("double"))
            .withColumn("day_of_year", dayofyear("sale_date").cast("double"))
            .withColumn("month", month("sale_date").cast("double"))
        )
        model_features = features.filter(col("lag_28").isNotNull()).persist(
            StorageLevel.MEMORY_AND_DISK
        )
        model_features.count()
        labeled_features = model_features.filter(
            col("future_day_count") == horizon_days
        )
        completed = True
        return model_features, labeled_features, max_date
    finally:
        daily.unpersist()
        if not completed and model_features is not None:
            model_features.unpersist()


def model_pipeline(model_name: str) -> Pipeline:
    indexer = StringIndexer(
        inputCol="product_id",
        outputCol="product_index",
        handleInvalid="keep",
    )
    encoder = OneHotEncoder(
        inputCols=["product_index"],
        outputCols=["product_vector"],
        handleInvalid="keep",
    )
    assembler = VectorAssembler(
        inputCols=list(FEATURE_COLUMNS),
        outputCol="features",
        handleInvalid="error",
    )
    if model_name == "linear_regression":
        estimator = LinearRegression(
            featuresCol="features",
            labelCol="label_7d",
            predictionCol="prediction",
            maxIter=20,
            regParam=0.1,
        )
    elif model_name == "random_forest":
        estimator = RandomForestRegressor(
            featuresCol="features",
            labelCol="label_7d",
            predictionCol="prediction",
            numTrees=10,
            maxDepth=5,
            featureSubsetStrategy="sqrt",
            seed=42,
        )
    else:
        raise ValueError(f"Unknown model: {model_name}")
    return Pipeline(stages=[indexer, encoder, assembler, estimator])


def evaluate_model(
    model_name: str,
    train: DataFrame,
    test: DataFrame,
    experiment_name: str,
    horizon_days: int,
    training_fraction: float,
) -> Tuple[float, float]:
    from pyspark.ml.evaluation import RegressionEvaluator

    pipeline = model_pipeline(model_name)
    with mlflow.start_run(run_name=model_name):
        params = {
            "model": model_name,
            "horizon_days": horizon_days,
            "feature_count": len(FEATURE_COLUMNS),
            "training_rows": train.count(),
            "training_fraction": training_fraction,
            "test_rows": test.count(),
            "test_strategy": "chronological_holdout",
        }
        if model_name == "linear_regression":
            params.update({"max_iter": 20, "reg_param": 0.1})
        else:
            params.update(
                {
                    "num_trees": 10,
                    "max_depth": 5,
                    "feature_subset_strategy": "sqrt",
                }
            )
        mlflow.log_params(params)
        fitted = pipeline.fit(train)
        predictions = fitted.transform(test).withColumn(
            "prediction", greatest(lit(0.0), col("prediction"))
        )
        rmse = RegressionEvaluator(
            labelCol="label_7d", predictionCol="prediction", metricName="rmse"
        ).evaluate(predictions)
        mae = RegressionEvaluator(
            labelCol="label_7d", predictionCol="prediction", metricName="mae"
        ).evaluate(predictions)
        mlflow.log_metrics({"rmse": rmse, "mae": mae})
        mlflow.set_tag("experiment_name", experiment_name)
        return rmse, mae


def latest_inventory(spark: SparkSession, root: Path) -> Optional[DataFrame]:
    inventory_path = root / "silver" / "inventory_changes"
    if not inventory_path.is_dir():
        logging.warning(
            "No Silver inventory_changes table at %s; skipping store-level risk join.",
            inventory_path,
        )
        return None

    changes = spark.read.format("delta").load(str(inventory_path))
    require_columns(
        changes,
        ("product_id", "store_id", "stock_quantity", "updated_at", "operation"),
        "silver/inventory_changes",
    )
    latest = Window.partitionBy("product_id", "store_id").orderBy(
        col("updated_at").desc(),
        col("kafka_partition").desc_nulls_last(),
        col("kafka_offset").desc_nulls_last(),
    )
    return (
        changes.withColumn("row_rank", row_number().over(latest))
        .filter(col("row_rank") == 1)
        .filter(~col("operation").eqNullSafe("d"))
        .select("product_id", "store_id", "stock_quantity", "updated_at")
    )


def build_store_forecasts(
    spark: SparkSession,
    root: Path,
    predictions: DataFrame,
    inventory: DataFrame,
) -> DataFrame:
    inventory_path = root / "silver" / "realtime_sales"
    events = None
    if inventory_path.is_dir():
        events = spark.read.format("delta").load(str(inventory_path))

    return allocate_store_forecasts(predictions, inventory, events)


def allocate_store_forecasts(
    predictions: DataFrame,
    inventory: DataFrame,
    events: Optional[DataFrame],
) -> DataFrame:
    if events is not None:
        max_event_date = events.agg(
            spark_max(to_date(col("event_timestamp"))).alias("max_event_date")
        ).first()["max_event_date"]
    else:
        max_event_date = None

    if max_event_date is not None:
        store_sales = (
            events.filter(
                (to_date(col("event_timestamp")) >= date_sub(lit(max_event_date), 27))
                & (col("quantity") > 0)
            )
            .groupBy("product_id", "store_id")
            .agg(spark_sum("quantity").alias("store_sales_units"))
        )
    else:
        store_sales = inventory.select("product_id", "store_id").limit(0).withColumn(
            "store_sales_units", lit(0).cast("long")
        )

    stores = inventory.join(store_sales, ["product_id", "store_id"], "left").withColumn(
        "store_sales_units", coalesce(col("store_sales_units"), lit(0))
    )
    by_product = Window.partitionBy("product_id")
    by_store_share = Window.partitionBy("product_id").orderBy(
        col("store_share").desc(), col("store_id").asc()
    )
    stores = (
        stores.withColumn(
            "total_store_sales",
            spark_sum(coalesce(col("store_sales_units"), lit(0))).over(by_product),
        )
        .withColumn(
            "store_count",
            count(lit(1)).over(by_product),
        )
        .withColumn(
            "store_share",
            when(
                col("total_store_sales") > 0,
                coalesce(col("store_sales_units"), lit(0))
                / col("total_store_sales"),
            ).otherwise(lit(1.0) / col("store_count")),
        )
        .withColumn(
            "store_allocation_method",
            when(
                col("total_store_sales") > 0,
                lit("synthetic_sales_share_28d"),
            ).otherwise(lit("synthetic_equal_split_no_sales")),
        )
    )
    allocated = (
        stores.join(predictions, "product_id", "inner")
        .withColumn("product_forecast_units_7d", col("forecast_units_7d"))
        .withColumn("product_predicted_revenue_7d", col("predicted_revenue_7d"))
        .withColumn(
            "allocated_floor",
            floor(col("forecast_units_7d") * col("store_share")).cast("long"),
        )
        .withColumn(
            "allocated_floor_total",
            spark_sum("allocated_floor").over(by_product),
        )
        .withColumn("allocation_rank", row_number().over(by_store_share))
        .withColumn(
            "forecast_units_7d",
            col("allocated_floor")
            + when(
                col("allocation_rank")
                <= col("forecast_units_7d") - col("allocated_floor_total"),
                lit(1),
            ).otherwise(lit(0)),
        )
        .withColumn(
            "predicted_revenue_7d",
            when(
                col("product_forecast_units_7d") > 0,
                col("product_predicted_revenue_7d") * col("store_share"),
            ).otherwise(lit(0.0)),
        )
        .withColumn(
            "forecast_horizon_days",
            datediff(col("forecast_end_date"), col("forecast_start_date")) + 1,
        )
        # Shared with the speed layer (stream_stock_alerts.py).
        .transform(
            lambda frame: apply_stock_risk_rules(
                frame,
                stock_column="stock_quantity",
                forecast_column="forecast_units_7d",
                horizon_days=col("forecast_horizon_days"),
            )
        )
        .withColumn(
            "forecast_evaluation_grain",
            lit("product_level_online_retail_ii"),
        )
        .select(
            "product_id",
            "store_id",
            "stock_quantity",
            "updated_at",
            "store_sales_units",
            "store_share",
            "store_allocation_method",
            "forecast_evaluation_grain",
            "forecast_start_date",
            "forecast_end_date",
            "forecast_units_7d",
            "predicted_revenue_7d",
            "predicted_shortage_units",
            "stockout_risk",
            "days_of_cover",
            "alert_level",
            "model_name",
            "model_rmse",
            "model_mae",
            "trained_through",
        )
    )
    return allocated


def main(argv: Optional[Sequence[str]] = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    args = parse_args(argv)
    if args.horizon_days < 1:
        raise ValueError("--horizon-days must be at least 1.")
    if args.test_days <= args.horizon_days:
        raise ValueError("--test-days must be greater than --horizon-days.")
    if not 0 < args.training_fraction <= 1:
        raise ValueError("--training-fraction must be greater than 0 and at most 1.")

    root = args.lakehouse_root
    spark = (
        SparkSession.builder.appName("RetailFlowGoldDemandML")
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
    model_features = None
    sampled_train = None
    final_train = None
    try:
        cube = build_gold_cube(spark, root)
        model_features, labeled_features, max_date = create_demand_features(
            cube, args.horizon_days
        )
        write_delta(
            labeled_features.drop("future_day_count"),
            root / "gold" / "demand_training_features",
        )

        test_start = max_date - timedelta(days=args.test_days)
        train_end = test_start - timedelta(days=args.horizon_days)
        train = labeled_features.filter(col("sale_date") < lit(train_end))
        test = labeled_features.filter(col("sale_date") >= lit(test_start))
        train_rows, test_rows = train.count(), test.count()
        if train_rows == 0 or test_rows == 0:
            raise ValueError(
                "Not enough dated history for the chronological train/test split "
                f"(train_rows={train_rows}, test_rows={test_rows}, "
                f"test_days={args.test_days}, horizon_days={args.horizon_days})."
            )
        sampled_train = (
            train
            if args.training_fraction == 1
            else train.sample(False, args.training_fraction, seed=42)
        ).persist(StorageLevel.MEMORY_AND_DISK)
        sampled_train_rows = sampled_train.count()
        if sampled_train_rows == 0:
            raise ValueError(
                "The sampled training set is empty; increase --training-fraction."
            )

        mlflow.set_tracking_uri(args.tracking_uri)
        mlflow.set_experiment(args.experiment_name)
        scores = {}
        for model_name in ("linear_regression", "random_forest"):
            rmse, mae = evaluate_model(
                model_name,
                sampled_train,
                test,
                args.experiment_name,
                args.horizon_days,
                args.training_fraction,
            )
            scores[model_name] = {"rmse": rmse, "mae": mae}
            logging.info("%s: RMSE=%.4f MAE=%.4f", model_name, rmse, mae)

        best_model = min(scores, key=lambda name: scores[name]["rmse"])
        forecast_features = model_features.filter(col("sale_date") == lit(max_date))
        final_train = (
            labeled_features
            if args.training_fraction == 1
            else labeled_features.sample(False, args.training_fraction, seed=42)
        ).persist(StorageLevel.MEMORY_AND_DISK)
        final_train_rows = final_train.count()
        if final_train_rows == 0:
            raise ValueError(
                "The final sampled training set is empty; increase --training-fraction."
            )
        with mlflow.start_run(run_name=f"{best_model}_final_fit"):
            mlflow.log_params(
                {
                    "model": best_model,
                    "horizon_days": args.horizon_days,
                    "training_rows": final_train_rows,
                    "training_fraction": args.training_fraction,
                    "test_strategy": "chronological_holdout",
                }
            )
            if best_model == "linear_regression":
                mlflow.log_params({"max_iter": 20, "reg_param": 0.1})
            else:
                mlflow.log_params(
                    {
                        "num_trees": 10,
                        "max_depth": 5,
                        "feature_subset_strategy": "sqrt",
                    }
                )
            mlflow.log_metrics(
                {
                    "holdout_rmse": scores[best_model]["rmse"],
                    "holdout_mae": scores[best_model]["mae"],
                }
            )
            mlflow.set_tag("selected_by", "lowest_holdout_rmse")
            final_model = model_pipeline(best_model).fit(final_train)
            mlflow.spark.log_model(final_model, artifact_path="model")

        predictions = (
            final_model.transform(forecast_features)
            .withColumn(
                "forecast_units_7d",
                spark_round(greatest(lit(0.0), col("prediction"))).cast("long"),
            )
            .withColumn(
                "predicted_revenue_7d",
                col("forecast_units_7d") * col("avg_unit_price_28d"),
            )
            .withColumn("forecast_start_date", date_add(lit(max_date), 1))
            .withColumn(
                "forecast_end_date",
                date_add(lit(max_date), args.horizon_days),
            )
            .withColumn("model_name", lit(best_model))
            .withColumn("model_rmse", lit(scores[best_model]["rmse"]))
            .withColumn("model_mae", lit(scores[best_model]["mae"]))
            .withColumn("trained_through", lit(max_date))
            .select(
                "product_id",
                "forecast_start_date",
                "forecast_end_date",
                "forecast_units_7d",
                "predicted_revenue_7d",
                "model_name",
                "model_rmse",
                "model_mae",
                "trained_through",
            )
        )
        forecast_count = write_delta(
            predictions, root / "gold" / "demand_forecasts"
        )
        inventory = latest_inventory(spark, root)
        replenishment_rows = 0
        if inventory is not None:
            risk = build_store_forecasts(
                spark,
                root,
                predictions,
                inventory,
            )
            write_delta(risk, root / "gold" / "demand_forecasts_by_store")
            replenishment_rows = write_delta(
                risk, root / "gold" / "replenishment_risk"
            )
            stockout_summary = risk.filter(col("stockout_risk")).agg(
                count(lit(1)).alias("at_risk_products"),
                spark_sum("predicted_shortage_units").alias("shortage_units"),
            ).first()
            if stockout_summary["at_risk_products"]:
                logging.warning(
                    "Projected stockout risk: %s product/store pairs, "
                    "%s shortage units; see Gold replenishment_risk.",
                    stockout_summary["at_risk_products"],
                    stockout_summary["shortage_units"],
                )
            if replenishment_rows == 0:
                logging.warning(
                    "No product IDs matched between Gold demand forecasts and "
                    "Silver inventory; replenishment_risk is empty."
                )

        for model_name, metrics in scores.items():
            print(
                f"{model_name}_rmse={metrics['rmse']:.6f} "
                f"{model_name}_mae={metrics['mae']:.6f}"
            )
        print(f"selected_model={best_model}")
        print(f"forecast_rows={forecast_count}")
        if inventory is not None:
            print(f"replenishment_risk_rows={replenishment_rows}")
        print(f"forecast_through={max_date}")
        print(f"gold_path={root / 'gold'}")
        print(f"mlflow_tracking_uri={args.tracking_uri}")
    finally:
        if final_train is not None:
            final_train.unpersist()
        if sampled_train is not None:
            sampled_train.unpersist()
        if model_features is not None:
            model_features.unpersist()
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

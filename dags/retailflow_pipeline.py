"""RetailFlow daily Lambda batch pipeline.

Bronze ingestion -> synthetic inventory seed -> wait for the continuous
Kafka consumers -> Silver -> Great Expectations -> Gold/ML forecasts ->
PostgreSQL publication -> Superset dashboard refresh -> 90-day Bronze purge.

The speed layer (sales/CDC Bronze consumers and the real-time stock alert
stream) runs continuously as Compose services, outside this DAG.
"""

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount


SPARK_IMAGE = "retailflow-spark:3.5.3"
SUPERSET_IMAGE = "retailflow-superset:4.1.1"
DELTA_PACKAGE = "io.delta:delta-spark_2.12:3.2.0"
KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"
POSTGRES_PACKAGE = "org.postgresql:postgresql:42.7.5"
LAKEHOUSE_VOLUME = os.environ.get(
    "RETAILFLOW_SPARK_VOLUME", "retailflow-main_spark_lakehouse"
)
DOCKER_NETWORK = os.environ.get("RETAILFLOW_DOCKER_NETWORK", "retailflow")
DOCKER_URL = "unix://var/run/docker.sock"
SPARK_CONFIG = (
    "--master 'local[2]' "
    "--driver-memory 1536m "
    "--conf spark.jars.ivy=/tmp/spark-ivy "
    "--conf spark.sql.session.timeZone=UTC "
    "--conf spark.sql.shuffle.partitions=16 "
    "--conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension "
    "--conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog "
)
POSTGRES_JDBC_ENVIRONMENT = {
    "POSTGRES_JDBC_URL": (
        "jdbc:postgresql://postgres:5432/" + os.environ.get("POSTGRES_DB", "retailflow")
    ),
    "POSTGRES_USER": os.environ.get("POSTGRES_USER", "retailflow"),
}
# Secrets go through private_environment so they are not rendered in the UI.
POSTGRES_SECRETS = {"POSTGRES_PASSWORD": os.environ.get("POSTGRES_PASSWORD", "")}


def spark_task(
    task_id,
    script_name,
    packages,
    arguments="",
    environment=None,
    private_environment=None,
):
    command = (
        "/opt/spark/bin/spark-submit "
        + SPARK_CONFIG
        + f"--packages {packages} "
        + f"/opt/spark/work/scripts/{script_name} {arguments}"
    ).strip()
    task_environment = {
        "MLFLOW_TRACKING_URI": "http://mlflow:5000",
    }
    if environment:
        task_environment.update(environment)

    return DockerOperator(
        task_id=task_id,
        image=SPARK_IMAGE,
        command=["bash", "-lc", command],
        docker_url=DOCKER_URL,
        network_mode=DOCKER_NETWORK,
        mounts=[
            Mount(
                source=LAKEHOUSE_VOLUME,
                target="/opt/spark/work/lakehouse",
                type="volume",
            )
        ],
        environment=task_environment,
        private_environment=private_environment or {},
        # 1.5 GB driver heap plus JVM/Python overhead. A job that exceeds this
        # is OOM-killed and retried instead of exhausting the Docker VM.
        mem_limit="2600m",
        mount_tmp_dir=False,
        auto_remove="success",
        execution_timeout=timedelta(hours=3),
    )


with DAG(
    dag_id="retailflow_daily_pipeline",
    description="Bronze, Silver, quality, Gold/ML, publication and Superset dashboard.",
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False,
    # Start automatically once the stack is up; later runs are daily.
    is_paused_upon_creation=False,
    max_active_runs=1,
    max_active_tasks=1,
    default_args={
        "owner": "khadija",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["retailflow", "lakehouse", "khadija"],
) as dag:
    historical_bronze = spark_task(
        "ingest_historical_bronze",
        "ingest_historical.py",
        DELTA_PACKAGE,
        "--skip-if-exists",
    )
    seed_inventory = spark_task(
        "seed_matching_demo_inventory",
        "seed_demo_inventory.py",
        f"{DELTA_PACKAGE},{POSTGRES_PACKAGE}",
        environment=POSTGRES_JDBC_ENVIRONMENT,
        private_environment=POSTGRES_SECRETS,
    )
    wait_for_streams = spark_task(
        "wait_for_continuous_bronze_streams",
        "wait_for_bronze_streams.py",
        DELTA_PACKAGE,
    )
    silver = spark_task(
        "transform_silver",
        "transform_silver.py",
        DELTA_PACKAGE,
    )
    quality = spark_task(
        "validate_silver_quality",
        "validate_silver_quality.py",
        DELTA_PACKAGE,
    )
    gold_ml = spark_task(
        "build_gold_and_forecasts",
        "build_gold_ml.py",
        DELTA_PACKAGE,
    )
    publish_dashboard = spark_task(
        "publish_superset_tables",
        "publish_dashboard.py",
        f"{DELTA_PACKAGE},{POSTGRES_PACKAGE}",
        environment=POSTGRES_JDBC_ENVIRONMENT,
        private_environment=POSTGRES_SECRETS,
    )
    superset_dashboard = DockerOperator(
        task_id="refresh_superset_dashboard",
        image=SUPERSET_IMAGE,
        command=["python", "/app/retailflow/bootstrap_dashboard.py"],
        docker_url=DOCKER_URL,
        network_mode=DOCKER_NETWORK,
        environment={
            "SUPERSET_URL": "http://superset:8088",
            "SUPERSET_ADMIN_USERNAME": os.environ.get("SUPERSET_ADMIN_USERNAME", "khadija"),
            "ANALYTICS_READONLY_USER": os.environ.get(
                "ANALYTICS_READONLY_USER", "retailflow_readonly"
            ),
            "POSTGRES_DB": os.environ.get("POSTGRES_DB", "retailflow"),
            "SUPERSET_ANALYST_USERNAME": os.environ.get(
                "SUPERSET_ANALYST_USERNAME", "analyste"
            ),
        },
        private_environment={
            "SUPERSET_ADMIN_PASSWORD": os.environ.get("SUPERSET_ADMIN_PASSWORD", ""),
            "ANALYTICS_READONLY_PASSWORD": os.environ.get(
                "ANALYTICS_READONLY_PASSWORD", ""
            ),
            "SUPERSET_ANALYST_PASSWORD": os.environ.get("SUPERSET_ANALYST_PASSWORD", ""),
        },
        mount_tmp_dir=False,
        auto_remove="success",
        execution_timeout=timedelta(minutes=30),
    )
    purge_expired_bronze = spark_task(
        "purge_bronze_past_90_days",
        "purge_expired_bronze.py",
        DELTA_PACKAGE,
        "--apply",
    )

    historical_bronze >> seed_inventory >> wait_for_streams >> silver
    silver >> quality >> gold_ml >> publish_dashboard
    publish_dashboard >> superset_dashboard >> purge_expired_bronze

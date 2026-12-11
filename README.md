# RetailFlow: Lakehouse, forecasting, and decision support

This repository implements the RetailFlow decision-support project, a Lambda
architecture for sales and stock forecasting. It covers ingestion, a
Bronze/Silver/Gold Delta Lakehouse, Great Expectations quality checks, Spark
MLlib demand forecasting tracked in MLflow, a real-time stockout alert speed
layer, Airflow orchestration, a Superset business dashboard, and Grafana
monitoring.

```text
Batch layer (Airflow, daily)
  Online Retail II workbook ──> Bronze ──> Silver ──> GE checks ──> Gold + MLlib/MLflow ──┐
  Simulated sales (Kafka) ────> Bronze ──> Silver                                         │
  PostgreSQL CDC (Debezium) ──> Bronze ──> Silver ──> replenishment risk ─────────────────┤
                                                                                          ▼
Speed layer (continuous)                                             PostgreSQL `analytics` ──> Superset
  PostgreSQL CDC (Debezium) ──> stream_stock_alerts.py ──────────────────────────────────────> Grafana
                                (live stock × Gold forecast, shared retailflow_rules)
Kafka ──> kafka-exporter ──> Prometheus ──> Grafana
```

See [`docs/proposal-traceability.md`](docs/proposal-traceability.md) for how
each commitment in the project proposal maps to code and evidence.

## Before the first run

You need Docker Desktop, Windows PowerShell, and Python on the host (for the
simulated-sales producer). Place the Online Retail II workbook at
`online_retail_II.xlsx` in the repository root. The workbook is intentionally
excluded from Git and copied into the Spark image at build time.

From the repository root, create your local environment file and start the
services:

```powershell
Copy-Item .env.example .env
docker compose config --quiet
docker compose up -d --build
docker compose ps
```

The example `.env` values are for local development only. Replace passwords and
secret keys before starting the optional Khadija services. Do not commit `.env`.
Wait for PostgreSQL, Kafka, and MLflow to show as healthy before continuing.

## Run the first end-to-end pipeline

Run these steps in order from PowerShell at the repository root. Spark jobs use
the helper below to keep the common options in one place:

```powershell
function Submit-RetailFlowJob {
    param(
        [Parameter(Mandatory = $true)][string]$ScriptName,
        [Parameter(Mandatory = $true)][string]$Packages,
        [string[]]$ScriptArgs = @()
    )

    $sparkArgs = @(
        '--master', 'spark://spark-master:7077',
        '--conf', 'spark.jars.ivy=/tmp/spark-ivy',
        '--packages', $Packages,
        '--conf', 'spark.executor.instances=1',
        '--conf', 'spark.executor.cores=2',
        '--conf', 'spark.executor.memory=2g',
        "/opt/spark/work/scripts/$ScriptName"
    ) + $ScriptArgs

    & docker compose exec -T spark-master /opt/spark/bin/spark-submit @sparkArgs
    if ($LASTEXITCODE -ne 0) {
        throw "Spark job failed: $ScriptName"
    }
}

$deltaPackages = 'io.delta:delta-spark_2.12:3.2.0'
$kafkaPackages = "$deltaPackages,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"
```

1. Register Debezium to capture PostgreSQL product and inventory changes:

   ```powershell
   .\scripts\register-debezium-connector.ps1
   ```

2. Read both workbook sheets into Bronze, then export a small reference sample
   for the simulated-sales producer:

   ```powershell
   Submit-RetailFlowJob -ScriptName 'ingest_historical.py' -Packages $deltaPackages
   .\scripts\export-event-reference.ps1
   ```

3. Produce five simulated sales events and ingest them into Bronze:

   ```powershell
   python .\scripts\produce_sales_events.py --max-events 5
   Submit-RetailFlowJob -ScriptName 'ingest_sales_stream.py' -Packages $kafkaPackages -ScriptArgs @('--once')
   ```

4. Ingest the available PostgreSQL CDC snapshot and changes into Bronze:

   ```powershell
   Submit-RetailFlowJob -ScriptName 'ingest_inventory_cdc.py' -Packages $kafkaPackages -ScriptArgs @('--once')
   ```

5. Build Silver tables, run the data-quality checks, and copy results into the
   workspace for inspection:

   ```powershell
   Submit-RetailFlowJob -ScriptName 'transform_silver.py' -Packages $deltaPackages
   Submit-RetailFlowJob -ScriptName 'validate_silver_quality.py' -Packages $deltaPackages
   .\scripts\export-lakehouse.ps1
   ```

6. Build the Gold analytics cube, train and evaluate both demand models, and
   publish the selected 7-day forecasts:

   ```powershell
   Submit-RetailFlowJob -ScriptName 'build_gold_ml.py' -Packages $deltaPackages
   ```

   MLflow is available at `http://localhost:5000`. The job writes Gold Delta
   tables into the shared Lakehouse volume and logs the evaluation runs and
   final model to the `RetailFlow-Demand-Forecast` experiment.

The checks report their pass/fail status and write reports under
`lakehouse-export/reports/great_expectations/`. The retention script is
optional and preview-only by default; see
[`docs/data-quality.md`](docs/data-quality.md) before considering `--apply`.

## Khadija: orchestration, dashboard, monitoring, and governance

The optional `khadija` profile runs the complete Lambda pipeline with no
manual steps after `up`. Copy `.env.example` to `.env`, set every password and
secret key (including `SUPERSET_ADMIN_PASSWORD`), then:

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
docker compose --profile khadija config --quiet
docker compose --profile khadija up -d --build
```

Give Docker Desktop at least 8 GB of memory (10 GB recommended) and stop
unrelated containers first. The profile runs about 20 containers plus Spark
jobs.

What starts automatically:

- **Airflow** (http://localhost:8082): the `retailflow_daily_pipeline` DAG is
  un-paused at creation and runs Bronze -> Silver -> quality -> Gold/ML ->
  publication -> Superset refresh -> 90-day purge immediately, then daily.
- **Speed layer**: the `stream-processors` service runs one Spark
  application with three streaming queries: the sales and CDC Bronze
  consumers, and `stream_stock_alerts.py`, which turns live CDC stock plus the
  batch forecast into alerts. The sales (10,000/h) and inventory (500/h)
  simulators feed it.
- **Superset** (http://localhost:8088/superset/dashboard/retailflow/): the
  administrator comes from `.env`. The dashboard, datasets, read-only database
  connection, and RBAC roles are created as code by the DAG's
  `refresh_superset_dashboard` task.
- **Grafana** (http://localhost:3000): three provisioned dashboards cover
  real-time stock alerts (10 s refresh), business KPIs, and Kafka monitoring.
  Prometheus is at http://localhost:9090.

See [`docs/khadija-deliverables.md`](docs/khadija-deliverables.md) for the
architecture, dashboards, RBAC, and troubleshooting, and
[`docs/security-rgpd.md`](docs/security-rgpd.md) for data governance and its
limitations.

### Tests

The 17 tests run in the Spark image; no running services are needed for the
15 unit tests:

```powershell
docker run --rm -v "${PWD}:/work" -w /work -e SPARK_HOME=/opt/spark `
  -e "PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip:/work/scripts" `
  --entrypoint python3 retailflow-spark:3.5.3 -m unittest discover -s tests -p "test_*.py"
```

The two PostgreSQL integration tests (`test_publish_dashboard`,
`test_seed_demo_inventory`) are skipped unless `POSTGRES_JDBC_URL`,
`POSTGRES_USER`, and `POSTGRES_PASSWORD` are set. They write to the
`analytics` schema and the `products`/`inventory` tables, so point them at a
scratch database, never the live one:

```powershell
docker compose exec -T postgres psql -U retailflow -d retailflow -c "CREATE DATABASE retailflow_test;"
Get-Content postgres\init-schema.sql | docker compose exec -T postgres psql -U retailflow -d retailflow_test
# then add to the docker run above:
#   --network retailflow -e "POSTGRES_JDBC_URL=jdbc:postgresql://postgres:5432/retailflow_test"
#   -e POSTGRES_USER=retailflow -e POSTGRES_PASSWORD=<from .env>
#   -e "PYSPARK_SUBMIT_ARGS=--packages io.delta:delta-spark_2.12:3.2.0,org.postgresql:postgresql:42.7.5 --conf spark.jars.ivy=/tmp/spark-ivy pyspark-shell"
docker compose exec -T postgres psql -U retailflow -d retailflow -c "DROP DATABASE retailflow_test;"
```

## Where the data lives

The active Lakehouse is in Docker's persistent `spark_lakehouse` volume at
`/opt/spark/work/lakehouse`. It is not stored in Git. Run
`.\scripts\export-lakehouse.ps1` to copy the current tables and reports to the
ignored `lakehouse-export/` folder.

The local `lakehouse/` folder is used by the event producer for its exported
historical reference sample. It is not the active Lakehouse. Do not use it as
the current Silver output.

`docker compose down` stops services but keeps their data. **Do not run
`docker compose down -v` unless you intend to delete the local database, Kafka,
and Lakehouse volumes.** Streaming checkpoints are also persistent; subsequent
`--once` runs process new events rather than replaying previously processed
ones.

## Team handoff

- **Ingestion/Bronze/Silver/data quality:** implemented in this repository.
- **Gold/ML:** implemented in `scripts/build_gold_ml.py`; details and outputs are
  documented in [`docs/analytics-ml.md`](docs/analytics-ml.md).
- **Orchestration/dashboard/monitoring/governance:** the Airflow pipeline, the
  Superset dashboard as code, the real-time stock alert speed layer, the
  provisioned Grafana dashboards, and the catalog/security documentation are
  described in [`docs/khadija-deliverables.md`](docs/khadija-deliverables.md).
- **Shared business rules:** stockout risk and alert levels are defined once
  in [`scripts/retailflow_rules.py`](scripts/retailflow_rules.py) and used by
  both the batch (Gold) and speed (streaming) paths.

For code and implementation details, see
[`docs/infrastructure.md`](docs/infrastructure.md),
[`docs/historical-ingestion.md`](docs/historical-ingestion.md),
[`docs/realtime-ingestion.md`](docs/realtime-ingestion.md),
[`docs/cdc-ingestion.md`](docs/cdc-ingestion.md), and
[`docs/data-quality.md`](docs/data-quality.md).

The workbook and generated Lakehouse outputs are intentionally not committed.
Each teammate should obtain the workbook through the agreed project source and
run the steps above locally, or receive generated outputs through the team's
approved file-sharing method.

# Team start prompt

Copy and send this message after the project changes have been pushed to the
shared repository.

---

## Getting started with RetailFlow

Please follow these steps from the repository root in Windows PowerShell.

### 1. Get the dataset

Download **Online Retail II**, the Excel file named `online_retail_II.xlsx`,
from the official [UCI dataset page](https://archive.ics.uci.edu/ml/datasets/Online+Retail+II.)
or use the copy from our agreed shared location. This is the Excel dataset, not
the project PDF or the similarly named "Online Retail" dataset.

The downloaded file is excluded from Git, so it will not arrive automatically
when you clone the repository. Place it at the repository root:

```text
online_retail_II.xlsx
```

Confirm that the file is in the expected location:

```powershell
Test-Path .\online_retail_II.xlsx
```

It should return `True`.

### 2. Prepare and start Docker

Install/start Docker Desktop. Create local settings, validate the Compose
configuration, and build/start the services:

```powershell
Copy-Item .env.example .env
docker compose config --quiet
docker compose up -d --build
docker compose ps
```

Wait for PostgreSQL, Kafka, and MLflow to show as healthy before continuing.
`.env.example` contains local development values only; do not commit `.env`.

### 3. Set up the Spark job helper

Paste this helper into the same PowerShell window. It runs a Spark job inside
the Docker Spark master with the required packages and settings:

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

### 4. Run ingestion, transformation, and quality checks in order

Register Debezium to capture PostgreSQL product and inventory changes:

```powershell
.\scripts\register-debezium-connector.ps1
```

Ingest the historical Excel sales into Bronze, then export a sample reference
file used by the simulated-sales producer:

```powershell
Submit-RetailFlowJob -ScriptName 'ingest_historical.py' -Packages $deltaPackages
.\scripts\export-event-reference.ps1
```

Produce five simulated sales events and ingest them into Bronze:

```powershell
python .\scripts\produce_sales_events.py --max-events 5
Submit-RetailFlowJob -ScriptName 'ingest_sales_stream.py' -Packages $kafkaPackages -ScriptArgs @('--once')
```

Ingest the available PostgreSQL CDC snapshot and changes into Bronze:

```powershell
Submit-RetailFlowJob -ScriptName 'ingest_inventory_cdc.py' -Packages $kafkaPackages -ScriptArgs @('--once')
```

Build the cleaned Silver tables, run Great Expectations checks, and export the
current Lakehouse tables and reports to the workspace:

```powershell
Submit-RetailFlowJob -ScriptName 'transform_silver.py' -Packages $deltaPackages
Submit-RetailFlowJob -ScriptName 'validate_silver_quality.py' -Packages $deltaPackages
.\scripts\export-lakehouse.ps1
```

### 5. Build Gold analytics and train the demand model

Run the Gold job after Silver validation:

```powershell
Submit-RetailFlowJob -ScriptName 'build_gold_ml.py' -Packages $deltaPackages
```

The job compares Linear Regression and Random Forest using a chronological
holdout, records RMSE/MAE and the selected Spark MLlib model in MLflow, and
writes the next seven days of product forecasts to Gold Delta.
Open [http://localhost:5000](http://localhost:5000) to inspect the
`RetailFlow-Demand-Forecast` experiment.

Online Retail II has no physical store identifier, so its forecast is at the
product level. When CDC inventory is present, the job joins that product
forecast to the latest product/store stock to produce replenishment risks.
See `docs\analytics-ml.md` for table definitions and limitations.

### 6. Find the results and continue the project

The active Lakehouse is in Docker's persistent `spark_lakehouse` volume at
`/opt/spark/work/lakehouse`. The export is placed in the ignored
`lakehouse-export\` folder. Quality reports are under
`lakehouse-export\reports\great_expectations\`.

The local `lakehouse\` folder is used by the sales-event producer for a
historical reference sample; it is not the active Silver output. The workbook
and generated Lakehouse data are not committed to Git. Each teammate should
obtain the workbook through the agreed project source and run the pipeline
locally, or receive generated outputs through the team's approved file-sharing
method.

The ingestion, Bronze/Silver, quality, and Gold/ML jobs are implemented. The
optional `khadija` Compose profile runs the whole Lambda pipeline
automatically: the Airflow DAG (un-paused at startup), the real-time stock
alert speed layer, the Superset dashboard built as code, three provisioned
Grafana dashboards, the metadata catalog, and the security/RGPD documentation.
Set `SUPERSET_ADMIN_PASSWORD` (and the other passwords) in `.env`, give Docker
Desktop at least 8 GB of memory, and start it with
`docker compose --profile khadija up -d --build`. See
`docs\khadija-deliverables.md` for URLs, logins, and troubleshooting.

`docker compose down` stops the services but preserves their data. **Do not run
`docker compose down -v` unless you intend to erase the local database, Kafka,
and Lakehouse volumes.** Streaming checkpoints persist too, so later `--once`
runs process new events instead of replaying already processed events.

The 90-day Bronze retention tool is optional and preview-only by default. Do
not use `--apply` unless an actual purge is intended; see
`docs\data-quality.md` first.

---

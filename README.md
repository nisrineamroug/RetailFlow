# RetailFlow: ingestion and Lakehouse

This repository implements the ingestion, Bronze/Silver Lakehouse, and data-quality
part of the project. Docker Compose runs PostgreSQL, Kafka, Debezium, and Spark.

```text
Online Retail II workbook ──> Bronze ──> Silver ──> Gold/ML (next work)
Simulated sales ────────────> Bronze ──> Silver
PostgreSQL CDC ─────────────> Bronze ──> Silver ──> Orchestration/dashboard (next work)
```

## Before the first run

You need Docker Desktop, Windows PowerShell, and Python on the host (for the
simulated-sales producer). Download the Online Retail II workbook and put it at
`online+retail+ii/online_retail_II.xlsx` in this repository. The workbook is
intentionally excluded from Git, and the Spark image build expects it there.

From the repository root, create your local environment file and start the
services:

```powershell
Copy-Item .env.example .env
docker compose config --quiet
docker compose up -d --build
docker compose ps
```

The example `.env` values are for local development only. Do not commit `.env`.
Wait for PostgreSQL and Kafka to show as healthy before continuing.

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

The checks report their pass/fail status and write reports under
`lakehouse-export/reports/great_expectations/`. The retention script is
optional and preview-only by default; see
[`docs/data-quality.md`](docs/data-quality.md) before considering `--apply`.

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
- **Gold/ML:** build on the Silver tables, especially `historical_sales`.
- **Orchestration/dashboard:** use the pipeline, Silver outputs, and quality
  reports.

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

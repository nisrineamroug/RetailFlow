# Silver data quality

The Silver transformation writes typed Delta datasets for historical sales,
simulated real-time sales, inventory updates, and product changes. Invalid
records are kept in `silver/rejected_records` with a rejection reason and a
raw-record snapshot; the original Bronze datasets are never modified.

Historical returns (negative quantities) remain valid and are marked as
`transaction_type = return`. Rows where the absolute quantity exceeds 100 are
retained and marked `quantity_outlier`. Repeated natural-key invoice lines are
deduplicated in Silver, with the additional copies recorded as rejected
`duplicate_invoice_line` rows.

Customer IDs are SHA-256 pseudonymized before Bronze persistence. Silver
contains no customer ID or pseudonym.

## Run transformations and Great Expectations (Windows PowerShell)

The Docker image pins Great Expectations in `requirements-quality.txt`.
Build/start the Spark services, then run Silver transformations:

```powershell
docker compose up -d --build spark-master spark-worker
docker compose exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.jars.ivy=/tmp/spark-ivy --packages io.delta:delta-spark_2.12:3.2.0 --conf spark.executor.instances=1 --conf spark.executor.cores=2 --conf spark.executor.memory=2g /opt/spark/work/scripts/transform_silver.py
```

Run the Great Expectations checks and demonstration cases:

```powershell
docker compose exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.jars.ivy=/tmp/spark-ivy --packages io.delta:delta-spark_2.12:3.2.0 --conf spark.executor.instances=1 --conf spark.executor.cores=2 --conf spark.executor.memory=2g /opt/spark/work/scripts/validate_silver_quality.py
```

The quality runner checks ordered schemas, Spark data types, required values,
valid quantity/price/timestamp/store ranges, and uniqueness of transaction or
source record IDs. Historical quantities outside [-100, 100] are retained and
flagged; the range expectation allows up to 2% outliers. It writes one JSON
report per suite under
`/opt/spark/work/lakehouse/reports/great_expectations` in the Docker volume.
It also runs a passing and a
deliberately failing in-memory dataset to demonstrate both outcomes. A failed
Silver suite writes its report before the job exits with an error.
Silver tables and quality reports are stored in the `spark_lakehouse` Docker
volume. To export all four lakehouse directories to the host for submission,
use:

```powershell
.\scripts\export-lakehouse.ps1
```

The exported copy is placed in the ignored `lakehouse-export/` folder, separate
from local Spark output or the original dataset.

## Bronze retention (90 days)

Bronze rows are retained for 90 days based on their `ingested_at` timestamp.
Preview expired-row counts first:

```powershell
docker compose exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.jars.ivy=/tmp/spark-ivy --packages io.delta:delta-spark_2.12:3.2.0 --conf spark.executor.instances=1 --conf spark.executor.cores=2 --conf spark.executor.memory=2g /opt/spark/work/scripts/purge_expired_bronze.py
```

Only run the same command with `--apply` when an actual purge is intended.
Expired rows are removed transactionally from historical, real-time, and CDC
Bronze tables. Delta's default 7-day safety window is retained before unreferenced
files are physically vacuumed; do not lower or bypass that safeguard while
streams or readers may be active.

When the optional `khadija` profile is enabled, Airflow runs the purge with
`--apply` after each successful daily publication. Outside that profile, the
script remains preview-only unless you explicitly add `--apply`.

Silver output schemas are intended for Lina's analytics work:

- `silver/historical_sales`: original invoice/product attributes, typed
  quantity and price, UTC timestamp, sale/return classification, and outlier
  flag. No customer identifier is included.
- `silver/realtime_sales`: product/store sales plus event, synthetic-field,
  and Kafka provenance metadata.
- `silver/inventory_changes` and `silver/product_changes`: typed PostgreSQL
  CDC snapshots/updates with their Kafka source coordinates.
- `silver/rejected_records`: raw record snapshot, rejection reason, source,
  and rejection timestamp for investigation.

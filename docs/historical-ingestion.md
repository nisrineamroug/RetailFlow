# Historical sales ingestion

The batch job reads both worksheets from the UCI Online Retail II workbook and
writes one Delta Bronze dataset. It preserves source fields as strings, adds
source file/sheet/row metadata and an ingestion timestamp, and stores the
customer identifier only as a SHA-256 pseudonym. The original customer ID is
never written to the staging CSV or Bronze output.
It also writes a small, non-PII sample of plausible positive sales lines to
`lakehouse/reference/historical_sales_events.json` for the event simulator.
The original Excel date serial is kept in `InvoiceDate`; the equivalent
ISO-formatted value is added as `invoice_timestamp_normalized` for Silver
timestamp parsing.

The workbook is streamed with Python's standard-library ZIP/XML support, so
the Spark image does not need an Excel package. The Delta Lake 3.2.0 runtime
is supplied to Spark 3.5.3 with `spark-submit --packages`.

## Run (Windows PowerShell)

From the repository root, build the Spark image with the workbook copied into it
and start Spark with the persistent named Lakehouse volume:

```powershell
docker compose up -d --build spark-master spark-worker
```

Submit the batch job:

```powershell
docker compose exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --packages io.delta:delta-spark_2.12:3.2.0 --conf spark.jars.ivy=/tmp/spark-ivy --conf spark.executor.instances=1 --conf spark.executor.cores=2 --conf spark.executor.memory=2g /opt/spark/work/scripts/ingest_historical.py
```

The command reports `rows_written` and the Delta path after it reads the
resulting Delta table back and verifies its row count and hash lengths.
Output is stored at `/opt/spark/work/lakehouse/bronze/historical_sales` in the
persistent `spark_lakehouse` Docker volume. Re-running the job replaces this
historical table, so it does not append duplicate rows.

Export the event reference to the host for the Python Kafka producer:

```powershell
.\scripts\export-event-reference.ps1
```

The script copies `historical_sales_events.json` into
`lakehouse/reference/` in the workspace.

Expected source fields are `Invoice`, `StockCode`, `Description`, `Quantity`,
`InvoiceDate`, `Price`, `Customer ID`, and `Country`. In Bronze, the customer
field is represented as `customer_id_sha256`; the remaining original values
are retained. Synthetic store IDs are not added to this historical dataset.

# Khadija: orchestration, dashboards, monitoring, and governance

The Khadija components run in the optional `khadija` Compose profile. They
turn the ingestion, Lakehouse, and ML jobs into a scheduled Lambda pipeline
with a business dashboard, real-time monitoring, and governance artefacts.

| Deliverable (proposal section 6) | Implementation |
| --- | --- |
| Orchestration of the whole chain with Airflow | [`dags/retailflow_pipeline.py`](../dags/retailflow_pipeline.py): DAG `retailflow_daily_pipeline` |
| Business dashboard with Superset | [`superset/bootstrap_dashboard.py`](../superset/bootstrap_dashboard.py): dashboard built as code by an Airflow task |
| Real-time monitoring with Grafana | Three provisioned dashboards in [`monitoring/grafana/dashboards`](../monitoring/grafana/dashboards) |
| Speed-layer alerting (Lambda, proposal section 3) | [`scripts/stream_stock_alerts.py`](../scripts/stream_stock_alerts.py) + shared rules in [`scripts/retailflow_rules.py`](../scripts/retailflow_rules.py) |
| Metadata catalogue | [`metadata/catalog.yml`](../metadata/catalog.yml) |
| RGPD and security documentation | [`security-rgpd.md`](security-rgpd.md) |

## Start the services

Requirements: Docker Desktop with at least **8 GB of memory available to its
Linux VM** (10 GB recommended), and the workbook at the repository root as
`online_retail_II.xlsx`.

The stack is sized for a single 8 GB VM:

| Component | Memory cap |
| --- | --- |
| `stream-processors` (3 streaming queries, 1 GB driver) | 1.9 GB |
| Each Airflow Spark task (1.5 GB driver) | 2.6 GB |
| Kafka / Kafka Connect heaps | 512 MB each |
| All other services at steady state | about 3 GB |

Do not run other memory-heavy containers or image builds while a DAG run is
in progress: if the VM runs out of memory, Docker stops responding until the
pressure clears, and Airflow loses its running task.
`spark-master`/`spark-worker` are only needed for the manual `spark-submit`
path in the README. You can stop them during DAG runs to free about
400 MB.

Create `.env` from `.env.example` and replace every `*_PASSWORD` and both
secret keys with long random values, then start the complete stack:

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
docker compose --profile khadija config --quiet
docker compose --profile khadija up -d --build
docker compose --profile khadija ps
```

If `.env` already exists, keep it and copy only the missing keys from
`.env.example` (notably `SUPERSET_ADMIN_PASSWORD`, which is required).

| Component | URL | Login |
| --- | --- | --- |
| Airflow | http://localhost:8082 | `AIRFLOW_ADMIN_USERNAME` / `AIRFLOW_ADMIN_PASSWORD` |
| Superset | http://localhost:8088/superset/dashboard/retailflow/ | `SUPERSET_ADMIN_USERNAME` / `SUPERSET_ADMIN_PASSWORD` (or the analyst account) |
| Grafana | http://localhost:3000 | `GRAFANA_ADMIN_USERNAME` / `GRAFANA_ADMIN_PASSWORD` |
| Prometheus | http://localhost:9090 | none (local only) |
| MLflow | http://localhost:5000 | none (local only) |

Nothing has to be clicked to get a first result. On startup the profile:

1. creates the Airflow and Superset administrators from `.env`;
2. registers the Debezium connector and creates the PostgreSQL read-only
   reporting role;
3. starts the continuous speed layer. The `stream-processors` service is one
   Spark application with three streaming queries: the Kafka -> Bronze
   consumers for sales and CDC, and the real-time stock-alert stream. The
   sales event simulator (10,000 events/hour) and the inventory change
   simulator (500 updates/hour) feed it;
4. un-pauses the Airflow DAG, which immediately runs the batch layer once,
   then daily.

Measured on an 8 CPU / 7.6 GB Docker VM, a full DAG run takes about
30 minutes: Bronze 4, seed 2, Silver 4.5, quality 2, Gold/ML 8.5,
publication 1.5, Superset under 1, and purge/vacuum 7.5. Measured results are
in [`proposal-traceability.md`](proposal-traceability.md#measured-results-end-to-end-run-2026-12-08).

## Lambda architecture as deployed

```text
                       ┌──────────── batch layer (Airflow, daily) ────────────┐
Online Retail II xlsx ─┤ Bronze ─> Silver ─> Great Expectations ─> Gold + MLlib │──> analytics.* (PostgreSQL)
                       └───────────────────────────────┬──────────────────────┘        │
                                                       │ gold/demand_forecasts_by_store │
Kafka sales events ──> Bronze ─> Silver (daily)        ▼                                ▼
Debezium CDC ────────> Bronze ─> Silver (daily)   speed layer (continuous):        Superset dashboard
              └──────> stream_stock_alerts.py ──> live stock x forecast ──────────> Grafana real-time
                                                  (retailflow_rules, shared)
```

* **Batch layer.** Two years of history train the demand model and produce
  the 7-day forecast per product, allocated to stores, every day.
* **Speed layer.** `stream_stock_alerts.py` consumes the Debezium inventory
  topic with Spark Structured Streaming (10-second micro-batches). It keeps the
  latest stock per product/store, joins it to the latest Gold forecast, and
  upserts `analytics.realtime_stock_status`. Transitions into an actionable
  level are appended to `analytics.realtime_stock_alerts`. When the batch layer
  publishes a new forecast version, every product/store is re-scored.
* **Shared business rules.** Both layers import
  [`retailflow_rules.py`](../scripts/retailflow_rules.py), so stockout risk,
  shortage units, days of cover, and the alert level are computed by the same
  code. This is the mitigation the proposal gives for the Lambda limitation
  (duplicated logic across the two paths).

| Alert level | Rule (stock vs. 7-day forecast) |
| --- | --- |
| `OUT_OF_STOCK` | stock is 0 |
| `CRITICAL` | stock covers fewer than 2 days of forecast demand |
| `WARNING` | stock is below the 7-day forecast |
| `OK` | stock covers the whole horizon |
| `NO_FORECAST` | no batch forecast for this product/store yet |

## Airflow pipeline

`retailflow_daily_pipeline` runs, one task after the other:

```text
ingest_historical_bronze -> seed_matching_demo_inventory -> wait_for_continuous_bronze_streams
  -> transform_silver -> validate_silver_quality -> build_gold_and_forecasts
  -> publish_superset_tables -> refresh_superset_dashboard -> purge_bronze_past_90_days
```

* Every task runs in an isolated container via `DockerOperator`, sharing the
  Lakehouse volume and Compose network. The Spark image ships a pre-resolved
  Ivy cache, so tasks do not download jars at run time.
* Passwords are passed with `private_environment` and are not shown in the
  Airflow "Rendered Template" view.
* The DAG is scheduled `@daily`, has no backfill, allows one active run, and
  retries each task once. A failing Great Expectations suite stops the run
  before Gold, so dashboards never show data from an invalid Silver layer.
* `ingest_historical_bronze` uses `--skip-if-exists`, so daily runs do not
  re-stamp the two-year snapshot. Run `ingest_historical.py` without that flag
  to refresh it intentionally.
* `publish_superset_tables` stages each Gold table as `analytics.stage_*`, then
  swaps tables and recreates views in a single PostgreSQL transaction.
  Dashboards never see a half-published state, and new Gold columns propagate
  without manual DDL.

Trigger an extra run from the UI or with:

```powershell
docker compose --profile khadija exec airflow-scheduler airflow dags trigger retailflow_daily_pipeline
```

## Superset business dashboard

`refresh_superset_dashboard` runs `bootstrap_dashboard.py` in the Superset
image after every publication. It uses the Superset REST API and is
idempotent: it creates or updates the read-only database connection
**RetailFlow Analytics**, one dataset per analytics view, 11 charts, and the
dashboard **RetailFlow - Pilotage des ventes & stocks**
(`/superset/dashboard/retailflow/`). It then runs every chart query through
the chart-data API and fails the task if any chart errors.

| Proposal KPI (section 4) | Chart | Dataset |
| --- | --- | --- |
| Taux de rupture de stock prévisionnel (produit / magasin) | Big number + bar chart by store + risk table per product/store | `v_store_stockout_rate`, `v_replenishment_risk` |
| Chiffre d'affaires prévisionnel à 7 jours | Big number | `v_forecast_kpis` |
| Top 10 des produits les plus demandés | Horizontal bars (forecast) and historical top 10 | `v_top_forecasts`, `v_top_selling_products` |
| Précision du modèle (RMSE / MAE, MLflow) | Table | `v_model_quality` |
| Alerting on imminent stockouts (speed layer) | Big number + live alert table | `v_realtime_stock_alerts` |

The dashboard refreshes every 60 seconds. To rebuild it by hand after the
analytics views exist:

```powershell
docker compose --profile khadija exec superset python /app/retailflow/bootstrap_dashboard.py
```

### Superset access control (RBAC)

| Account | Roles | Can do |
| --- | --- | --- |
| `SUPERSET_ADMIN_USERNAME` (khadija) | Admin | Everything, including SQL Lab and security settings |
| `SUPERSET_ANALYST_USERNAME` (analyste) | Gamma + `RetailFlow_Data_Reader` | View the dashboard and explore the eight RetailFlow datasets only |

`RetailFlow_Data_Reader` holds only `datasource_access` on the RetailFlow
datasets, not on the database or other schemas. The database connection
itself uses the PostgreSQL `retailflow_readonly` role (SELECT on `analytics`
only), with DML, CTAS, and file upload disabled. Leave
`SUPERSET_ANALYST_PASSWORD` empty to skip creating the analyst account.

## Grafana monitoring

Grafana provisions its data sources and three dashboards (folder
*RetailFlow*) at startup:

| Dashboard | Refresh | Content |
| --- | --- | --- |
| RetailFlow - Real-time stock alerts | 10 s | Out-of-stock, critical, and warning counts; freshness; CDC-to-alert latency; alerts per minute by level; live alert table; alert log |
| RetailFlow - Business KPIs | 5 min | Forecast revenue/units, store stockout rate, top 10s, model quality, revenue trend |
| RetailFlow - Kafka monitoring | 15 s | Topic message rates and messages per topic over the last hour (kafka-exporter -> Prometheus) |

Spark Structured Streaming keeps Kafka offsets in its checkpoints rather than
committing consumer-group offsets, so kafka-exporter cannot report consumer lag
for RetailFlow's consumers. The real-time dashboard's freshness and
CDC-to-alert latency panels measure the speed layer end to end instead.

The real-time dashboard is populated as soon as the speed layer has read the
CDC snapshot, before the first batch run, with every pair shown as
`NO_FORECAST`. Alert levels appear once the batch layer has published
forecasts. Business KPIs appear after the first successful DAG run.

Screenshots of every dashboard (including the Superset view as the
restricted analyst account) are in [`screenshots/`](screenshots/).

## Data limitations shown to users

Online Retail II has no store identifiers. Product-level predictions are
trained and evaluated only on that product-level history. Store-level
figures, including the stock and the stockout rates, come from a **synthetic**
allocation: the last 28 days of simulated store sales shares, or an equal
split. Store inventory is seeded deterministically, then changed by a
simulator. The Superset dashboard states this in its header. Store-level
forecasts have no independently validated RMSE/MAE.

## Metadata, RGPD, and security

The machine-readable catalogue in
[`../metadata/catalog.yml`](../metadata/catalog.yml) lists every data product
(layer, source, grain, classification, personal data, retention, owner,
lineage) and the dashboards with their access model. Detailed controls and
their limits are in [`security-rgpd.md`](security-rgpd.md).

This Docker Compose environment is a local teaching/demo stack, not a
production security boundary. Kafka and PostgreSQL listeners are not TLS
protected, and the local named volumes have no application-managed encryption
at rest. Protect the host disk with OS-level encryption (for example
BitLocker) and do not expose these ports to an untrusted network.

## Troubleshooting

* **Docker stops responding during a run.** The Linux VM ran out of memory.
  Stop unrelated containers, raise Docker Desktop's memory limit (or `memory=`
  in `%UserProfile%\.wslconfig`), then `docker compose --profile khadija up -d`.
  Airflow retries the interrupted task.
* **A shell script fails with `set: pipefail: invalid option name`.** The file
  has Windows CRLF line endings. `.gitattributes` forces LF for `*.sh`; re-check
  out the file or convert it.
* **Superset charts show "no data".** The DAG has not finished
  `publish_superset_tables` yet; check its state in Airflow.

# Proposal traceability

This table maps each commitment in the project proposal (*Fiche de
Proposition de Projet – RetailFlow*) to the implementation and to the evidence
that shows it works. Status: **Done**, **Done, with a documented limit**, or
**Partial**.

Figures marked *measured* come from the end-to-end run of
`retailflow_daily_pipeline` on 2026-12-08 (Docker Desktop, 8 CPUs, 7.6 GB VM).

## 1. Business problem

| Commitment | Implementation | Evidence | Status |
| --- | --- | --- | --- |
| Real-time view of sales and stock | Kafka sales consumer and Debezium CDC consumer into Bronze; speed layer `stream_stock_alerts.py` into `analytics.realtime_stock_status` | Grafana *RetailFlow - Real-time stock alerts* (10 s refresh) | Done |
| Predict future demand per product and store | `build_gold_ml.py` → `gold.demand_forecasts`, `gold.demand_forecasts_by_store` | MLflow experiment `RetailFlow-Demand-Forecast`; Superset top-10 chart | Done, with a documented limit (store split is synthetic; see section 4) |
| Optimise replenishment, reduce stockouts and overstock | `gold.replenishment_risk` (shortage units, days of cover, alert level) | Superset table *Risque de rupture par produit / magasin* | Done |

## 2. Data sources

| Source in proposal | Implementation | Measured | Status |
| --- | --- | --- | --- |
| Kafka real-time sales, ~10,000 events/h | `produce_sales_events.py` (default 10,000/h) → topic `retailflow.sales.events` → `ingest_sales_stream.py` → `bronze.realtime_sales` | Producer and Kafka message-rate panel | Done |
| Debezium CDC on PostgreSQL catalogue + stock, ~500 updates/h | `simulate_inventory_updates.py` (`CDC_EVENTS_PER_HOUR=500`) → Debezium `retailflow.public.{products,inventory}` → `ingest_inventory_cdc.py` → `bronze.postgres_cdc` | 15,922 product/store stock rows captured | Done |
| Batch history, 2 years, ~1M rows | UCI Online Retail II workbook (Dec 2009 – Dec 2011) → `ingest_historical.py` → `bronze.historical_sales` | 1,067,371 rows written (525,461 + 541,910) | Done (source is `.xlsx`; the job stages it as CSV for Spark) |

## 3. Lambda architecture

| Commitment | Implementation | Status |
| --- | --- | --- |
| Batch path: 2-year trends, model training | Airflow DAG `retailflow_daily_pipeline`: Bronze → Silver → Great Expectations → Gold + Spark MLlib → publication | Done |
| Speed path: instant stock updates, imminent-stockout alerts | `stream_stock_alerts.py`, Spark Structured Streaming, 10 s micro-batches on the CDC topic | Done |
| Gold fusion: batch predictions × real-time stock → replenishment alerts | Batch: `replenishment_risk` joins forecasts to the latest CDC stock. Speed: each micro-batch joins live stock to `gold.demand_forecasts_by_store` and re-scores everything when a new forecast version is published | Done |
| Limitation: duplicated business logic, mitigated by shared Spark modules | `scripts/retailflow_rules.py`, imported by both `build_gold_ml.py` and `stream_stock_alerts.py`; tests in `tests/test_retailflow_rules.py` | Done |

## 4. Predictive question and decision KPIs

*"Quel sera le volume de ventes du produit X dans le magasin Y sur les 7
prochains jours ?"*

The model predicts 7-day demand per product. It compares Linear Regression and
Random Forest on a chronological holdout and selects the lower RMSE. Online
Retail II has **no store identifier**, so the per-store figure allocates the
product forecast by recent simulated store sales shares. That limit is
documented in [`analytics-ml.md`](analytics-ml.md) and shown in the dashboard
header.

| Dashboard KPI in proposal | Superset chart | Grafana panel | Status |
| --- | --- | --- | --- |
| Taux de rupture de stock prévisionnel (produit / magasin) | Big number, bar chart by store, product/store risk table | *Projected stockout rate by store* | Done |
| Chiffre d'affaires prévisionnel à 7 jours | Big number | *Projected revenue (7 days)* | Done |
| Top 10 des produits les plus demandés | Forecast top 10 and historical top 10 | Both top-10 tables | Done |
| Précision du modèle (RMSE / MAE) dans MLflow | *Précision du modèle* table | *Model quality* table | Done; MLflow logs both models' RMSE/MAE |

## 5. Personal data and RGPD

| Measure in proposal | Implementation | Status |
| --- | --- | --- |
| Pseudonymisation: SHA-256 of the customer ID from Bronze onward | `ingest_historical.py` hashes `Customer ID` before writing staging CSV or Bronze; the raw ID is never persisted | Done, with a documented limit: unsalted SHA-256 can be brute-forced on small ID spaces; [`security-rgpd.md`](security-rgpd.md) recommends a keyed HMAC for production |
| Minimisation: only date, product, quantity, store in Silver/Gold | Silver/Gold carry no customer identifier or pseudonym; simulated events carry none | Partial: Silver also keeps invoice ID, price, and country for revenue and invoice counts (documented) |
| Right to erasure: purge Bronze after 90 days | `purge_expired_bronze.py --apply`, the last DAG task; speed-layer alert log purged after 90 days | Done for retention. Individual subject-erasure requests are not automated (documented) |
| Security: encryption at rest and RBAC | RBAC: PostgreSQL read-only `analytics` role; Superset Admin vs. Gamma + `RetailFlow_Data_Reader` (per-dataset access); Grafana sign-up disabled; Airflow secrets via `private_environment` | RBAC done. Encryption at rest is **not** provided by the stack; it relies on host disk encryption (BitLocker), as documented |

## Measured results (end-to-end run, 2026-12-08)

| Stage | Result | Task duration |
| --- | --- | --- |
| Bronze historical | 1,067,371 rows; 5,000-row non-PII event reference | 4 min |
| Synthetic inventory seed | 5,304 products × 3 stores = 15,912 rows (+10 demo rows) | 2 min |
| Silver | 1,033,029 historical lines; 2,401 real-time sales; 16,056 inventory and 5,309 product changes; 34,342 quarantined records (mostly duplicate invoice lines) | 4.5 min |
| Great Expectations | 4/4 suites passed (49 expectations); demo valid set passed, demo invalid set failed as designed | 2 min |
| Gold + MLlib | Linear Regression RMSE 127.05 / MAE 29.19 (selected) vs. Random Forest RMSE 130.66 / MAE 33.61, both fitted on a reproducible 1% training sample (31,224 rows, seed 42) and scored on the full 259,313-row chronological holdout; 5,278 product forecasts; 385 product/store pairs at stockout risk (33,243 shortage units) | 8.5 min |
| Publication | `sales_daily` 598,768 rows; forecasts 5,278; store forecasts and risk 15,834 each | 1.5 min |
| Superset dashboard | 8 datasets, 11 charts, all verified through the chart-data API | < 1 min |
| Bronze purge | 0 expired rows (all data ingested the same day) | 7.5 min (Delta vacuum) |
| Speed layer | 15,922 product/store pairs scored live: 69 CRITICAL + 317 WARNING = 386 actionable, consistent with the 385 at-risk pairs from the batch layer; median CDC-to-alert latency ≈ 10 s (10 s micro-batches) | continuous |
| Kafka throughput | sales ≈ 2.7 msg/s (≈ 9,700/h); inventory CDC ≈ 0.14 msg/s (≈ 500/h) | continuous |

The holdout RMSE is high relative to the MAE because demand is heavy-tailed: a
few wholesale orders of thousands of units dominate the squared error. The
model is a baseline that answers the proposal's question at the product level.
Screenshots of every dashboard are in [`screenshots/`](screenshots/).

## 6. Roles

| Member | Scope in proposal | Main artefacts |
| --- | --- | --- |
| Nisrine | Kafka + Debezium, Bronze, Silver, Great Expectations | `ingest_*.py`, `register_debezium_connector.py`, `transform_silver.py`, `validate_silver_quality.py`, `purge_expired_bronze.py` |
| Lina | Gold cube, features, MLlib models, MLflow | `build_gold_ml.py`, `docs/analytics-ml.md` |
| Khadija | Airflow, Superset, Grafana, catalogue, RGPD and security | `dags/retailflow_pipeline.py`, `superset/bootstrap_dashboard.py`, `stream_stock_alerts.py`, `retailflow_rules.py`, `monitoring/`, `metadata/catalog.yml`, `docs/security-rgpd.md` |

## Technology stack

Every technology listed in the proposal is used: Kafka, Debezium, PostgreSQL,
Spark (Structured Streaming and SQL), Delta Lake, Great Expectations, Spark
MLlib, MLflow, Airflow, Superset, Grafana, and Docker Compose. Prometheus and
kafka-exporter were added to feed Grafana's Kafka metrics.

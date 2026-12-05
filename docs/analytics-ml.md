# Gold analytics and demand forecasting

The Gold/ML job (`scripts/build_gold_ml.py`) starts from
`silver/historical_sales`, builds the analytics cube and dimensions as Delta
tables, then compares Spark MLlib Linear Regression and Random Forest models.
MLflow stores model parameters, holdout metrics, and the final fitted Spark
pipeline.

## Important grain limitation

Online Retail II contains invoice date, product, quantity, price, customer ID,
and country. It does **not** contain a physical `store_id`. The historical model
therefore forecasts product-level demand; it does not claim store-specific
accuracy. Country is retained as a geography dimension in the Gold cube.
When Silver CDC inventory is available, the product forecast is joined to each
current product/store stock level to produce a replenishment-risk table. This
join requires matching product identifiers; the sample PostgreSQL seed uses
`P001`-style IDs, while the workbook uses its own `StockCode` values. Without a
shared product key or an explicit mapping, the risk table can be empty.

## Gold tables

All tables are written below `/opt/spark/work/lakehouse/gold`:

| Table | Grain / purpose |
| --- | --- |
| `sales_daily` | Sale date × product × country; sales/returns units, revenue, invoice and line counts |
| `dim_date` | Calendar attributes for dates present in the history |
| `dim_product` | Product identifier and observed name |
| `dim_country` | Country values from the source |
| `demand_training_features` | Product/day lags, rolling statistics, calendar features and next-7-day target |
| `demand_forecasts` | Product-level demand and revenue forecast for the next 7 days |
| `replenishment_risk` | Forecast joined to latest CDC stock by product/store, when that table exists |

Returns remain visible in the cube but are excluded from the positive-demand
target. Features include product identity, lagged demand (1/7/14/28 days),
rolling means and sums, recent average selling price, and calendar fields.
Missing product-days inside each product's observed history are filled with
zero. Products need at least 29 calendar days of history to have the 28-day
lag required by the model; newer products are not forecast. The label is the
total quantity over the **seven days after** the feature date, so the model
never uses future sales as an input.

The holdout starts 56 days before the last observed date; its target windows
end at the last observed date (override the window with `--test-days`). Training
rows whose seven-day target window would cross the holdout boundary are excluded
to prevent temporal leakage. Both models are evaluated on the same holdout using RMSE and
MAE; the lower-RMSE model is selected, refit on the configured fraction of all labeled history, and used
for the next seven days. Negative predictions are floored at zero. Revenue is
estimated by multiplying forecast units by the recent 28-day average selling
price.

For the local Compose resource profile, model fitting uses a reproducible 1%
sample of training rows by default (`--training-fraction 0.01`, seed 42); the
chronological holdout and Gold feature table remain complete. The selected
model is refit on the same fraction of all labeled history. Use
`--training-fraction 1` to train on every labeled row when more compute is
available. Linear Regression uses 20 iterations; Random Forest uses 10 trees,
depth 5, and the square-root feature subset strategy. These settings and the
actual sampled row counts are logged to MLflow.

## Run

Run after Bronze ingestion, Silver transformation, and quality checks:

```powershell
Submit-RetailFlowJob -ScriptName 'build_gold_ml.py' -Packages $deltaPackages
```

The default experiment is `RetailFlow-Demand-Forecast`; its tracking endpoint is
`http://localhost:5000`. In Docker Compose, MLflow uses a SQLite backend and
stores model artifacts in the persistent Lakehouse volume. The Spark service
uses `http://mlflow:5000` as its tracking URI. To change the test window or
horizon, pass for example:

```powershell
Submit-RetailFlowJob -ScriptName 'build_gold_ml.py' -Packages $deltaPackages -ScriptArgs @('--test-days', '84', '--horizon-days', '7')
```

The trained holdout metrics and selected model are printed at completion. The
forecast table is designed for downstream dashboards and the inventory join;
the model is logged in MLflow but is not registered or automatically deployed.

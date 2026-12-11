# RetailFlow security and RGPD notes

## Data inventory and purpose

| Data | Purpose | Personal data | Layer and access |
| --- | --- | --- | --- |
| Online Retail II customer ID | Source reconciliation only | Yes; pseudonymized as SHA-256 before Bronze persistence | Bronze only; restrict to data engineering |
| Historical product, quantity, price, date, and country | Trend and demand model | No direct customer identifier in Silver/Gold | Silver and aggregated Gold |
| Simulated sales event | Demonstrate streaming and stock monitoring | No customer identifier in the current event schema | Kafka, Bronze, Silver |
| Product and inventory CDC | Stock visibility and replenishment-risk join | No direct personal data in current source schema | Kafka, Bronze, Silver |
| Real-time stock status and alert log | Speed-layer stockout alerting | None (product, store, stock, forecast) | PostgreSQL `analytics`; alert log kept 90 days |
| Airflow/Grafana/Superset accounts and logs | Service operation and audit | Account identifiers may identify staff | Restrict to administrators; retain only as needed |

The customer digest is pseudonymized, not anonymized. Plain SHA-256 is
vulnerable to guessing when identifiers have a small search space. Do not
re-identify or join it to other data. A production deployment should assess a
keyed HMAC or tokenization service, with the key held outside the data plane.
The current Silver transformations remove the customer digest; Gold and
dashboard outputs contain no customer identifier.

The current Silver historical table also retains invoice ID, product name,
unit price, country, and technical provenance fields. Price and country support
the revenue and geography analysis; invoice ID currently supports distinct
invoice counts. This is broader than the proposal's minimum-field target and
should be reviewed before handling real customer data. Remove or aggregate
fields that are not demonstrably needed by a dashboard or model.

## Retention and deletion

The speed-layer alert log `analytics.realtime_stock_alerts` is purged by
the streaming job after 90 days (`detected_at`). It contains no personal data.

Bronze datasets have a 90-day policy based on `ingested_at`. The
`scripts/purge_expired_bronze.py` command is preview-only unless `--apply` is
explicitly supplied; it retains Delta's seven-day file safety window. The
daily Airflow pipeline applies the purge after successful publication. Delta
time-travel history and backups also need a separately defined expiry policy.

The demo has no subject lookup or automated individual erasure workflow.
Because historical rows are not linked to the pseudonym in Silver, deletion
requests must be assessed against source copies, Bronze history, Delta
versions, backups, exports, and logs. Do not claim that deleting the current
Bronze row alone fulfills an erasure request.

## Access and secrets

- Keep `.env`, downloaded workbooks, Lakehouse data, and generated exports out
  of source control. Use unique local passwords and secret keys from
  `.env.example`; never reuse them outside this demonstration.
- Airflow, Superset, and Grafana accounts are separate. Disable public
  signup; Grafana signup is disabled in Compose. Grant only the roles needed
  for administration, analysis, and read-only dashboard use.
- The optional-profile startup job creates a PostgreSQL read-only reporting
  role with SELECT rights on the `analytics` schema and default privileges for
  future published tables. Airflow and publishing still use the local database
  owner account.
- Role-based access control (RBAC) is applied as code at three levels:

  | Layer | Role | Scope |
  | --- | --- | --- |
  | PostgreSQL | `retailflow_readonly` | `CONNECT` plus `SELECT` on schema `analytics` only, with no access to `public` operational tables. Used by Superset and Grafana. |
  | Superset | `Admin` (`SUPERSET_ADMIN_USERNAME`) | Administration, SQL Lab, and security settings |
  | Superset | `Gamma` + `RetailFlow_Data_Reader` (`SUPERSET_ANALYST_USERNAME`) | Dashboard viewing and exploration of the eight RetailFlow datasets only; `RetailFlow_Data_Reader` holds only per-dataset `datasource_access` |
  | Grafana | Administrator only; sign-up disabled | Dashboards are provisioned read-only (`editable: false`) |

  The Superset database connection disallows DML, CTAS/CVAS, and file upload.
  `superset/bootstrap_dashboard.py` re-applies these settings on every DAG run,
  which also corrects manual drift.
- Airflow passes database and Superset passwords to task containers through
  `private_environment`, so they are not shown in the "Rendered Template" view.
  They are still visible to anyone with access to the Docker host.
- The Airflow scheduler has Docker socket access to launch Spark jobs. A
  Docker socket grants host-level control; only run this stack on a trusted
  development machine with trusted DAG code.
- The demo uses plaintext Kafka, PostgreSQL, and inter-container traffic and
  local Docker volumes. Compose does not encrypt data volumes at rest; host
  disk encryption (such as BitLocker) is an external prerequisite and was not
  verified by the application. Production requires TLS, managed secret
  storage, encryption at rest, network restrictions, least-privilege service
  accounts, audit logging, and tested backup/restore.

## Incident and change handling

Limit access to operational logs and exports, do not place secrets or raw
customer IDs in logs, rotate credentials after suspected exposure, and inspect
the Docker service logs before sharing output. Changes to source fields,
dataset grain, retention, or downstream sharing must update
[`../metadata/catalog.yml`](../metadata/catalog.yml) and this document.

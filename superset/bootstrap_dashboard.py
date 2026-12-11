"""Create or refresh the RetailFlow business dashboard in Superset.

Idempotent "dashboard as code" using the Superset REST API:

1. registers the read-only PostgreSQL `analytics` connection,
2. creates/refreshes one dataset per published analytics view,
3. creates/updates the charts that answer the proposal's decision KPIs,
4. lays them out on the `retailflow` dashboard,
5. applies RBAC: a least-privilege data role plus an optional analyst user,
6. runs every chart query through the chart-data API to verify it.

Run inside the RetailFlow Superset image (Airflow does this after each
publication), or manually:

    docker compose --profile khadija exec superset \
        python /app/retailflow/bootstrap_dashboard.py
"""

import json
import logging
import os
import re
import sys
import time
from typing import Dict, List, Optional

import requests


DATABASE_NAME = "RetailFlow Analytics"
SCHEMA = "analytics"
DASHBOARD_SLUG = "retailflow"
DASHBOARD_TITLE = "RetailFlow - Pilotage des ventes & stocks"
DATA_ROLE = "RetailFlow_Data_Reader"
ACTIONABLE_LEVELS = ("OUT_OF_STOCK", "CRITICAL", "WARNING")

DATASETS = (
    "v_forecast_kpis",
    "v_top_forecasts",
    "v_top_selling_products",
    "v_store_stockout_rate",
    "v_sales_trend",
    "v_model_quality",
    "v_replenishment_risk",
    "v_realtime_stock_alerts",
)

INTRO_MARKDOWN = """\
## RetailFlow - Pilotage des ventes & stocks

**Chemin batch** : prévision de la demande à 7 jours (Spark MLlib, suivi MLflow),
republiée chaque jour par Airflow. **Chemin temps réel** : stocks PostgreSQL
captés par Debezium/Kafka et croisés avec la prévision (speed layer) pour
alerter des ruptures imminentes.

*Limite* : Online Retail II ne contient pas d'identifiant magasin. La
répartition par magasin est synthétique (parts de ventes simulées sur 28 jours,
sinon répartition égale) ; RMSE/MAE s'appliquent au niveau produit.
"""


def rison_string(value: str) -> str:
    return "'" + value.replace("!", "!!").replace("'", "!'") + "'"


def slug(text: str) -> str:
    return re.sub(r"[^a-z0-9]+", "_", text.lower()).strip("_")


def sql_metric(expression: str, label: str) -> Dict:
    return {
        "expressionType": "SQL",
        "sqlExpression": expression,
        "label": label,
        "hasCustomLabel": True,
        "optionName": f"metric_{slug(label)}",
    }


def sql_filter(expression: str) -> Dict:
    return {
        "expressionType": "SQL",
        "sqlExpression": expression,
        "clause": "WHERE",
        "subject": None,
        "operator": None,
        "comparator": None,
        "isExtra": False,
        "isNew": False,
        "filterOptionName": f"filter_{slug(expression)[:40]}",
    }


class SupersetClient:
    def __init__(self, base_url: str):
        self.base_url = base_url.rstrip("/")
        self.session = requests.Session()
        self.session.headers["Referer"] = self.base_url

    def url(self, path: str) -> str:
        return f"{self.base_url}{path}"

    def wait_until_healthy(self, timeout_seconds: int = 600) -> None:
        deadline = time.monotonic() + timeout_seconds
        while True:
            try:
                if self.session.get(self.url("/health"), timeout=5).ok:
                    return
            except requests.RequestException:
                pass
            if time.monotonic() > deadline:
                raise TimeoutError(f"Superset at {self.base_url} did not become healthy")
            logging.info("Waiting for Superset at %s", self.base_url)
            time.sleep(5)

    def login(self, username: str, password: str) -> None:
        response = self.session.post(
            self.url("/api/v1/security/login"),
            json={
                "username": username,
                "password": password,
                "provider": "db",
                "refresh": True,
            },
            timeout=30,
        )
        self.check(response, "login")
        token = response.json()["access_token"]
        self.session.headers["Authorization"] = f"Bearer {token}"
        csrf = self.session.get(self.url("/api/v1/security/csrf_token/"), timeout=30)
        self.check(csrf, "CSRF token")
        self.session.headers["X-CSRFToken"] = csrf.json()["result"]

    @staticmethod
    def check(response: requests.Response, action: str) -> None:
        if not response.ok:
            raise RuntimeError(
                f"Superset {action} failed: HTTP {response.status_code} {response.text[:800]}"
            )

    def request(self, method: str, path: str, **kwargs) -> Dict:
        response = self.session.request(method, self.url(path), timeout=120, **kwargs)
        self.check(response, f"{method} {path}")
        return response.json() if response.content else {}

    def list_all(self, resource: str) -> List[Dict]:
        items: List[Dict] = []
        page = 0
        while True:
            body = self.request(
                "GET",
                f"/api/v1/{resource}/",
                params={"q": f"(page:{page},page_size:100)"},
            )
            batch = body.get("result", [])
            items.extend(batch)
            if len(batch) < 100:
                return items
            page += 1


def ensure_database(client: SupersetClient, uri: str) -> int:
    client.request(
        "POST",
        "/api/v1/database/test_connection/",
        json={"database_name": DATABASE_NAME, "sqlalchemy_uri": uri},
    )
    payload = {
        "database_name": DATABASE_NAME,
        "sqlalchemy_uri": uri,
        "expose_in_sqllab": True,
        "allow_ctas": False,
        "allow_cvas": False,
        "allow_dml": False,
        "allow_run_async": False,
        "allow_file_upload": False,
    }
    existing = [
        database
        for database in client.list_all("database")
        if database.get("database_name") == DATABASE_NAME
    ]
    if existing:
        database_id = existing[0]["id"]
        client.request("PUT", f"/api/v1/database/{database_id}", json=payload)
        logging.info("Updated database connection %s (id=%s)", DATABASE_NAME, database_id)
        return database_id
    database_id = client.request("POST", "/api/v1/database/", json=payload)["id"]
    logging.info("Created database connection %s (id=%s)", DATABASE_NAME, database_id)
    return database_id


def ensure_datasets(client: SupersetClient, database_id: int) -> Dict[str, int]:
    existing = {
        dataset["table_name"]: dataset["id"]
        for dataset in client.list_all("dataset")
        if dataset.get("schema") == SCHEMA
        and (dataset.get("database") or {}).get("id") == database_id
    }
    dataset_ids = {}
    for table_name in DATASETS:
        if table_name in existing:
            dataset_id = existing[table_name]
            client.request("PUT", f"/api/v1/dataset/{dataset_id}/refresh")
            logging.info("Refreshed dataset %s.%s (id=%s)", SCHEMA, table_name, dataset_id)
        else:
            dataset_id = client.request(
                "POST",
                "/api/v1/dataset/",
                json={"database": database_id, "schema": SCHEMA, "table_name": table_name},
            )["id"]
            logging.info("Created dataset %s.%s (id=%s)", SCHEMA, table_name, dataset_id)
        dataset_ids[table_name] = dataset_id
    return dataset_ids


def big_number(key, title, dataset, metric, number_format, subheader, filters=()):
    return {
        "key": key,
        "title": title,
        "dataset": dataset,
        "viz_type": "big_number_total",
        "form_data": {
            "metric": metric,
            "adhoc_filters": [sql_filter(expression) for expression in filters],
            "header_font_size": 0.4,
            "subheader_font_size": 0.15,
            "subheader": subheader,
            "y_axis_format": number_format,
            "time_format": "smart_date",
        },
        "query": {"columns": [], "metrics": [metric], "where": " AND ".join(filters)},
    }


def bar_chart(key, title, dataset, x_axis, metric, number_format, row_limit, horizontal):
    return {
        "key": key,
        "title": title,
        "dataset": dataset,
        "viz_type": "echarts_timeseries_bar",
        "form_data": {
            "x_axis": x_axis,
            "metrics": [metric],
            "groupby": [],
            "adhoc_filters": [],
            "row_limit": row_limit,
            "orientation": "horizontal" if horizontal else "vertical",
            "x_axis_sort": metric["label"],
            "x_axis_sort_asc": horizontal,
            "x_axis_title": "",
            "y_axis_format": number_format,
            "show_legend": False,
            "show_value": True,
            "rich_tooltip": True,
            "color_scheme": "supersetColors",
            "truncateXAxis": True,
        },
        "query": {
            "columns": [x_axis],
            "metrics": [metric],
            "orderby": [[metric, False]],
            "row_limit": row_limit,
        },
    }


def table_chart(key, title, dataset, columns, order_by, row_limit, filters=(), formats=None):
    return {
        "key": key,
        "title": title,
        "dataset": dataset,
        "viz_type": "table",
        "form_data": {
            "query_mode": "raw",
            "all_columns": list(columns),
            "order_by_cols": [json.dumps([column, ascending]) for column, ascending in order_by],
            "adhoc_filters": [sql_filter(expression) for expression in filters],
            "row_limit": row_limit,
            "server_pagination": False,
            "include_search": True,
            "page_length": 10,
            "table_timestamp_format": "%Y-%m-%d %H:%M:%S",
            "show_cell_bars": False,
            "color_pn": True,
            # Per-column d3 number formats, e.g. one decimal for days of cover.
            "column_config": {
                column: {"d3NumberFormat": number_format}
                for column, number_format in (formats or {}).items()
            },
        },
        "query": {
            "columns": list(columns),
            "metrics": None,
            "orderby": [[column, ascending] for column, ascending in order_by],
            "row_limit": row_limit,
            "where": " AND ".join(filters),
        },
    }


def chart_specs() -> List[Dict]:
    actionable = ", ".join(f"'{level}'" for level in ACTIONABLE_LEVELS)
    revenue = sql_metric("SUM(predicted_revenue_7d)", "CA prévisionnel 7 j (GBP)")
    units = sql_metric("SUM(forecast_units_7d)", "Unités prévues 7 j")
    stockout_rate = sql_metric(
        "SUM(at_risk_product_count)::float / NULLIF(SUM(forecasted_product_count), 0)",
        "Taux de rupture prévisionnel",
    )
    critical_alerts = sql_metric("COUNT(*)", "Alertes critiques")
    store_rate = sql_metric("MAX(stockout_rate)", "Taux de rupture")
    historical_units = sql_metric("SUM(units_sold)", "Unités vendues")
    weekly_revenue = sql_metric("SUM(gross_revenue)", "CA (GBP)")

    trend = {
        "key": "sales_trend",
        "title": "Tendance historique du chiffre d'affaires (hebdomadaire)",
        "dataset": "v_sales_trend",
        "viz_type": "echarts_timeseries_line",
        "form_data": {
            "x_axis": "sale_date",
            "time_grain_sqla": "P1W",
            "metrics": [weekly_revenue],
            "groupby": [],
            "adhoc_filters": [
                {
                    "clause": "WHERE",
                    "comparator": "No filter",
                    "expressionType": "SIMPLE",
                    "operator": "TEMPORAL_RANGE",
                    "subject": "sale_date",
                }
            ],
            "row_limit": 10000,
            "y_axis_format": "SMART_NUMBER",
            "rich_tooltip": True,
            "show_legend": False,
            "markerEnabled": False,
            "zoomable": True,
            "color_scheme": "supersetColors",
        },
        "query": {
            "columns": [
                {
                    "timeGrain": "P1W",
                    "columnType": "BASE_AXIS",
                    "sqlExpression": "sale_date",
                    "label": "sale_date",
                    "expressionType": "SQL",
                }
            ],
            "metrics": [weekly_revenue],
            "row_limit": 10000,
        },
    }
    return [
        big_number(
            "kpi_revenue", "Chiffre d'affaires prévisionnel à 7 jours", "v_forecast_kpis",
            revenue, "SMART_NUMBER", "GBP, somme des prévisions produit × prix moyen 28 j",
        ),
        big_number(
            "kpi_units", "Volume de ventes prévisionnel à 7 jours", "v_forecast_kpis",
            units, "SMART_NUMBER", "unités, tous produits",
        ),
        big_number(
            "kpi_stockout_rate", "Taux de rupture de stock prévisionnel",
            "v_store_stockout_rate", stockout_rate, ".1%",
            "couples produit/magasin dont le stock < prévision 7 j",
        ),
        big_number(
            "kpi_realtime_alerts", "Alertes de rupture critiques (temps réel)",
            "v_realtime_stock_alerts", critical_alerts, "SMART_NUMBER",
            "OUT_OF_STOCK + CRITICAL (< 2 jours de couverture)",
            filters=("alert_level IN ('OUT_OF_STOCK', 'CRITICAL')",),
        ),
        bar_chart(
            "top10_forecast", "Top 10 des produits les plus demandés (prévision 7 j)",
            "v_top_forecasts", "product_label", units, "SMART_NUMBER", 10, True,
        ),
        bar_chart(
            "top10_historical", "Top 10 des produits les plus vendus (historique 2 ans)",
            "v_top_selling_products", "product_label", historical_units,
            "SMART_NUMBER", 10, True,
        ),
        bar_chart(
            "stockout_by_store", "Taux de rupture prévisionnel par magasin",
            "v_store_stockout_rate", "store_id", store_rate, ".1%", 50, False,
        ),
        trend,
        table_chart(
            "replenishment_risk", "Risque de rupture par produit / magasin (à réapprovisionner)",
            "v_replenishment_risk",
            (
                "product_id", "product_name", "store_id", "stock_quantity",
                "forecast_units_7d", "predicted_shortage_units", "days_of_cover",
                "alert_level",
            ),
            (("predicted_shortage_units", False), ("product_id", True)),
            500,
            filters=("stockout_risk",),
            formats={"days_of_cover": ",.1f"},
        ),
        table_chart(
            "realtime_alerts", "Alertes de rupture en temps réel (speed layer)",
            "v_realtime_stock_alerts",
            (
                "stock_updated_at", "product_id", "product_name", "store_id",
                "stock_quantity", "forecast_units_7d", "days_of_cover", "alert_level",
            ),
            (("stock_updated_at", False),),
            500,
            filters=(f"alert_level IN ({actionable})",),
            formats={"days_of_cover": ",.1f"},
        ),
        table_chart(
            "model_quality", "Précision du modèle (holdout produit, suivi MLflow)",
            "v_model_quality",
            ("model_name", "rmse", "mae", "trained_through"),
            (("rmse", True),),
            10,
            formats={"rmse": ",.2f", "mae": ",.2f"},
        ),
    ]


def query_context(dataset_id: int, form_data: Dict, query: Dict) -> Dict:
    return {
        "datasource": {"id": dataset_id, "type": "table"},
        "force": False,
        "queries": [
            {
                "columns": query.get("columns", []),
                "metrics": query.get("metrics"),
                "orderby": query.get("orderby", []),
                "row_limit": query.get("row_limit", 1000),
                "filters": [],
                "extras": {"where": query.get("where", ""), "having": ""},
                "annotation_layers": [],
                "applied_time_extras": {},
                "url_params": {},
                "custom_params": {},
                "custom_form_data": {},
                "series_limit": 0,
                "order_desc": True,
            }
        ],
        "form_data": form_data,
        "result_format": "json",
        "result_type": "full",
    }


def ensure_dashboard(client: SupersetClient) -> int:
    for dashboard in client.list_all("dashboard"):
        if dashboard.get("slug") == DASHBOARD_SLUG:
            return dashboard["id"]
    dashboard_id = client.request(
        "POST",
        "/api/v1/dashboard/",
        json={"dashboard_title": DASHBOARD_TITLE, "slug": DASHBOARD_SLUG, "published": True},
    )["id"]
    logging.info("Created dashboard %s (id=%s)", DASHBOARD_SLUG, dashboard_id)
    return dashboard_id


def ensure_charts(
    client: SupersetClient, dataset_ids: Dict[str, int], dashboard_id: int
) -> Dict[str, int]:
    existing = {
        chart["slice_name"]: chart["id"] for chart in client.list_all("chart")
    }
    chart_ids = {}
    for spec in chart_specs():
        dataset_id = dataset_ids[spec["dataset"]]
        form_data = {
            "datasource": f"{dataset_id}__table",
            "viz_type": spec["viz_type"],
            **spec["form_data"],
        }
        payload = {
            "slice_name": spec["title"],
            "viz_type": spec["viz_type"],
            "datasource_id": dataset_id,
            "datasource_type": "table",
            "params": json.dumps(form_data),
            "query_context": json.dumps(query_context(dataset_id, form_data, spec["query"])),
            "dashboards": [dashboard_id],
        }
        if spec["title"] in existing:
            chart_id = existing[spec["title"]]
            client.request("PUT", f"/api/v1/chart/{chart_id}", json=payload)
        else:
            chart_id = client.request("POST", "/api/v1/chart/", json=payload)["id"]
        chart_ids[spec["key"]] = chart_id
        logging.info("Chart %s -> id=%s", spec["key"], chart_id)
    return chart_ids


def dashboard_layout(chart_ids: Dict[str, int]) -> Dict:
    titles = {spec["key"]: spec["title"] for spec in chart_specs()}
    rows = [
        [("markdown", 12, 24)],
        [("kpi_revenue", 3, 34), ("kpi_units", 3, 34), ("kpi_stockout_rate", 3, 34),
         ("kpi_realtime_alerts", 3, 34)],
        [("top10_forecast", 6, 62), ("top10_historical", 6, 62)],
        [("stockout_by_store", 4, 56), ("sales_trend", 8, 56)],
        [("replenishment_risk", 12, 58)],
        [("realtime_alerts", 8, 66), ("model_quality", 4, 66)],
    ]
    layout = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
        "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
        "HEADER_ID": {"id": "HEADER_ID", "type": "HEADER", "meta": {"text": DASHBOARD_TITLE}},
    }
    for row_index, row in enumerate(rows):
        row_id = f"ROW-{row_index}"
        layout["GRID_ID"]["children"].append(row_id)
        layout[row_id] = {
            "type": "ROW",
            "id": row_id,
            "children": [],
            "parents": ["ROOT_ID", "GRID_ID"],
            "meta": {"background": "BACKGROUND_TRANSPARENT"},
        }
        for key, width, height in row:
            parents = ["ROOT_ID", "GRID_ID", row_id]
            if key == "markdown":
                component_id = "MARKDOWN-intro"
                layout[component_id] = {
                    "type": "MARKDOWN",
                    "id": component_id,
                    "children": [],
                    "parents": parents,
                    "meta": {"width": width, "height": height, "code": INTRO_MARKDOWN},
                }
            else:
                component_id = f"CHART-{key}"
                layout[component_id] = {
                    "type": "CHART",
                    "id": component_id,
                    "children": [],
                    "parents": parents,
                    "meta": {
                        "width": width,
                        "height": height,
                        "chartId": chart_ids[key],
                        "sliceName": titles[key],
                    },
                }
            layout[row_id]["children"].append(component_id)
    return layout


def update_dashboard(client: SupersetClient, dashboard_id: int, chart_ids: Dict[str, int]) -> None:
    layout = dashboard_layout(chart_ids)
    metadata = {
        "positions": layout,
        "refresh_frequency": 60,
        "color_scheme": "supersetColors",
        "cross_filters_enabled": True,
        "expanded_slices": {},
        "label_colors": {},
        "timed_refresh_immune_slices": [],
    }
    client.request(
        "PUT",
        f"/api/v1/dashboard/{dashboard_id}",
        json={
            "dashboard_title": DASHBOARD_TITLE,
            "slug": DASHBOARD_SLUG,
            "published": True,
            "position_json": json.dumps(layout),
            "json_metadata": json.dumps(metadata),
        },
    )
    logging.info("Dashboard layout updated with %s charts", len(chart_ids))


def ensure_rbac(client: SupersetClient, dataset_ids: Dict[str, int]) -> None:
    roles = {role["name"]: role["id"] for role in client.list_all("security/roles")}
    if DATA_ROLE not in roles:
        roles[DATA_ROLE] = client.request(
            "POST", "/api/v1/security/roles/", json={"name": DATA_ROLE}
        )["id"]
        logging.info("Created role %s", DATA_ROLE)

    wanted = {f"(id:{dataset_id})" for dataset_id in dataset_ids.values()}
    permission_ids = [
        item["id"]
        for item in client.list_all("security/permissions-resources")
        if (item.get("permission") or {}).get("name") == "datasource_access"
        and (item.get("view_menu") or {}).get("name", "").startswith(f"[{DATABASE_NAME}].")
        and any((item.get("view_menu") or {}).get("name", "").endswith(suffix) for suffix in wanted)
    ]
    if len(permission_ids) != len(wanted):
        raise RuntimeError(
            f"Expected {len(wanted)} dataset permissions, found {len(permission_ids)}"
        )
    client.request(
        "POST",
        f"/api/v1/security/roles/{roles[DATA_ROLE]}/permissions",
        json={"permission_view_menu_ids": permission_ids},
    )
    logging.info("Role %s grants datasource_access on %s datasets", DATA_ROLE, len(permission_ids))

    username = os.environ.get("SUPERSET_ANALYST_USERNAME")
    password = os.environ.get("SUPERSET_ANALYST_PASSWORD")
    if not username or not password:
        logging.info("No analyst account configured; skipping analyst user.")
        return
    payload = {
        "first_name": "RetailFlow",
        "last_name": "Analyst",
        "username": username,
        "email": os.environ.get("SUPERSET_ANALYST_EMAIL", f"{username}@example.invalid"),
        "active": True,
        "roles": [roles["Gamma"], roles[DATA_ROLE]],
        "password": password,
    }
    users = {user["username"]: user["id"] for user in client.list_all("security/users")}
    if username in users:
        client.request("PUT", f"/api/v1/security/users/{users[username]}", json=payload)
        logging.info("Updated analyst user %s (Gamma + %s)", username, DATA_ROLE)
    else:
        client.request("POST", "/api/v1/security/users/", json=payload)
        logging.info("Created analyst user %s (Gamma + %s)", username, DATA_ROLE)


def verify_charts(client: SupersetClient, chart_ids: Dict[str, int]) -> None:
    failures = []
    for key, chart_id in chart_ids.items():
        response = client.session.get(
            client.url(f"/api/v1/chart/{chart_id}/data/"),
            params={"format": "json", "type": "full", "force": "true"},
            timeout=120,
        )
        if not response.ok:
            failures.append(f"{key}: HTTP {response.status_code} {response.text[:300]}")
            continue
        result = response.json()["result"][0]
        if result.get("error"):
            failures.append(f"{key}: {result['error']}")
            continue
        print(f"chart_{key}_rows={result.get('rowcount')}")
    if failures:
        raise RuntimeError("Chart verification failed:\n" + "\n".join(failures))


def analytics_uri() -> str:
    from urllib.parse import quote

    user = os.environ.get("ANALYTICS_READONLY_USER", "retailflow_readonly")
    password = os.environ["ANALYTICS_READONLY_PASSWORD"]
    host = os.environ.get("ANALYTICS_DB_HOST", "postgres")
    port = os.environ.get("ANALYTICS_DB_PORT", "5432")
    database = os.environ.get("POSTGRES_DB", "retailflow")
    return (
        f"postgresql+psycopg2://{quote(user, safe='')}:{quote(password, safe='')}"
        f"@{host}:{port}/{database}"
    )


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    client = SupersetClient(os.environ.get("SUPERSET_URL", "http://superset:8088"))
    client.wait_until_healthy()
    client.login(os.environ["SUPERSET_ADMIN_USERNAME"], os.environ["SUPERSET_ADMIN_PASSWORD"])

    database_id = ensure_database(client, analytics_uri())
    dataset_ids = ensure_datasets(client, database_id)
    dashboard_id = ensure_dashboard(client)
    chart_ids = ensure_charts(client, dataset_ids, dashboard_id)
    update_dashboard(client, dashboard_id, chart_ids)
    ensure_rbac(client, dataset_ids)
    verify_charts(client, chart_ids)
    print(f"dashboard_url=/superset/dashboard/{DASHBOARD_SLUG}/")
    return 0


if __name__ == "__main__":
    sys.exit(main())

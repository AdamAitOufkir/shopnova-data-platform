"""Create the ShopNova Superset database, datasets, charts and dashboard."""

import json
import os
import time
from urllib.parse import urljoin

import requests


BASE_URL = os.environ.get("SUPERSET_URL", "http://superset:8088")
USERNAME = os.environ["SUPERSET_ADMIN_USERNAME"]
PASSWORD = os.environ["SUPERSET_ADMIN_PASSWORD"]
DATABASE_NAME = "ShopNova Gold"
TABLES = (
    "gold_metrics",
    "fact_orders",
    "customer_segments",
    "customer_recommendations",
)
VIRTUAL_DATASETS = {
    "kpi_daily": """
select
    order_date::date as order_date,
    revenue::numeric as revenue,
    order_count::integer as order_count,
    average_basket_value::numeric as average_basket_value,
    cancellation_rate::double precision as cancellation_rate
from gold_metrics
""",
    "kpi_top_products": """
select
    p.name as product_name,
    sum(i.quantity::integer) as units_sold,
    sum(i.line_total::numeric) as revenue
from fact_order_items i
join fact_orders o on o.order_id = i.order_id
join dim_products p on p.product_id = i.product_id
where o.status in ('paid', 'shipped')
group by p.name
""",
}
# Dashboard rows, as lists of (slice name, width out of 12, height).
LAYOUT = (
    (("Average basket", 6, 30), ("Cancellation rate", 6, 30)),
    (("Daily revenue", 6, 60), ("Top 10 products by revenue", 6, 60)),
    (("Order status distribution", 6, 60), ("Customer segments", 6, 60)),
    (("Daily revenue and average basket", 6, 60), ("Top recommendations", 6, 60)),
)


def sql_metric(expression, label):
    return {"expressionType": "SQL", "sqlExpression": expression, "label": label}


def dashboard_position(title, chart_ids):
    position = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
        "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
        "HEADER_ID": {"type": "HEADER", "id": "HEADER_ID", "meta": {"text": title}},
    }
    for row_index, row in enumerate(LAYOUT):
        row_id = f"ROW-{row_index}"
        position["GRID_ID"]["children"].append(row_id)
        position[row_id] = {
            "type": "ROW",
            "id": row_id,
            "children": [],
            "parents": ["ROOT_ID", "GRID_ID"],
            "meta": {"background": "BACKGROUND_TRANSPARENT"},
        }
        for slice_name, width, height in row:
            chart_id = chart_ids[slice_name]
            key = f"CHART-{chart_id}"
            position[row_id]["children"].append(key)
            position[key] = {
                "type": "CHART",
                "id": key,
                "children": [],
                "parents": ["ROOT_ID", "GRID_ID", row_id],
                "meta": {"chartId": chart_id, "width": width, "height": height, "sliceName": slice_name},
            }
    return position


def request(session, method, path, **kwargs):
    response = session.request(method, urljoin(BASE_URL, path), timeout=30, **kwargs)
    if not response.ok:
        raise RuntimeError(f"Superset {method} {path} failed: {response.status_code} {response.text}")
    return response


def wait_for_superset():
    for _ in range(60):
        try:
            if requests.get(urljoin(BASE_URL, "/health"), timeout=3).ok:
                return
        except requests.RequestException:
            pass
        time.sleep(2)
    raise RuntimeError("Superset did not become ready within 120 seconds")


def main():
    wait_for_superset()
    session = requests.Session()
    login = request(
        session,
        "POST",
        "/api/v1/security/login",
        json={"username": USERNAME, "password": PASSWORD, "provider": "db", "refresh": True},
    ).json()
    session.headers["Authorization"] = f"Bearer {login['access_token']}"
    csrf = request(session, "GET", "/api/v1/security/csrf_token/").json()["result"]
    session.headers["X-CSRFToken"] = csrf

    databases = request(session, "GET", "/api/v1/database/?q=(page:0,page_size:100)").json()["result"]
    database = next((item for item in databases if item["database_name"] == DATABASE_NAME), None)
    if database is None:
        database = request(
            session,
            "POST",
            "/api/v1/database/",
            json={
                "database_name": DATABASE_NAME,
                "sqlalchemy_uri": os.environ["SUPERSET_GOLD_SQLALCHEMY_URI"],
                "expose_in_sqllab": True,
                "allow_ctas": False,
                "allow_cvas": False,
                "allow_dml": False,
                "configuration_method": "sqlalchemy_form",
            },
        ).json()
    database_id = database["id"]

    datasets = request(session, "GET", "/api/v1/dataset/?q=(page:0,page_size:100)").json()["result"]
    dataset_ids = {}
    for table in TABLES:
        existing = next(
            (
                item
                for item in datasets
                if item["table_name"] == table and item["database"]["id"] == database_id
            ),
            None,
        )
        if existing is None:
            existing = request(
                session,
                "POST",
                "/api/v1/dataset/",
                json={"database": database_id, "schema": "public", "table_name": table},
            ).json()
        dataset_ids[table] = existing["id"]

    # The serving copy stores Gold columns as text; these SQL datasets cast them for KPI charts.
    for name, query in VIRTUAL_DATASETS.items():
        existing = next(
            (
                item
                for item in datasets
                if item["table_name"] == name and item["database"]["id"] == database_id
            ),
            None,
        )
        if existing is None:
            existing = request(
                session,
                "POST",
                "/api/v1/dataset/",
                json={"database": database_id, "schema": "public", "table_name": name, "sql": query},
            ).json()
        else:
            request(session, "PUT", f"/api/v1/dataset/{existing['id']}", json={"sql": query})
        request(session, "PUT", f"/api/v1/dataset/{existing['id']}/refresh")
        dataset_ids[name] = existing["id"]

    charts = [
        {
            "slice_name": "Average basket",
            "viz_type": "big_number_total",
            "dataset": "kpi_daily",
            "params": {
                "metric": sql_metric("SUM(revenue) / NULLIF(SUM(order_count), 0)", "Average basket (USD)"),
                "y_axis_format": ",.2f",
                "subheader": "USD per valid order (paid or shipped)",
            },
        },
        {
            "slice_name": "Cancellation rate",
            "viz_type": "big_number_total",
            "dataset": "kpi_daily",
            "params": {
                "metric": sql_metric("MAX(cancellation_rate)", "Cancellation rate"),
                "y_axis_format": ".1%",
                "subheader": "Cancelled orders / all orders",
            },
        },
        {
            "slice_name": "Daily revenue",
            "viz_type": "echarts_timeseries_bar",
            "dataset": "kpi_daily",
            "params": {
                "x_axis": "order_date",
                "time_grain_sqla": "P1D",
                "metrics": [sql_metric("SUM(revenue)", "Revenue (USD)")],
                "groupby": [],
                "show_value": True,
                "y_axis_format": ",.0f",
                "x_axis_time_format": "%Y-%m-%d",
                "row_limit": 1000,
            },
        },
        {
            "slice_name": "Top 10 products by revenue",
            "viz_type": "echarts_timeseries_bar",
            "dataset": "kpi_top_products",
            "params": {
                "x_axis": "product_name",
                "metrics": [sql_metric("SUM(revenue)", "Revenue (USD)")],
                "groupby": [],
                "orientation": "horizontal",
                "show_value": True,
                "y_axis_format": ",.0f",
                "x_axis_sort": "Revenue (USD)",
                "x_axis_sort_asc": True,
                "row_limit": 10,
            },
        },
        {
            "slice_name": "Daily revenue and average basket",
            "viz_type": "table",
            "dataset": "gold_metrics",
            "params": {"query_mode": "raw", "all_columns": ["order_date", "revenue", "average_basket_value"], "order_by_cols": []},
        },
        {
            "slice_name": "Order status distribution",
            "viz_type": "pie",
            "dataset": "fact_orders",
            "params": {"groupby": ["status"], "metric": "count"},
        },
        {
            "slice_name": "Customer segments",
            "viz_type": "pie",
            "dataset": "customer_segments",
            "params": {"groupby": ["segment"], "metric": "count"},
        },
        {
            "slice_name": "Top recommendations",
            "viz_type": "table",
            "dataset": "customer_recommendations",
            "params": {"query_mode": "raw", "all_columns": ["customer_id", "recommended_product_id", "co_purchase_count"], "order_by_cols": []},
        },
    ]
    chart_ids = {}
    existing_charts = request(session, "GET", "/api/v1/chart/?q=(page:0,page_size:100)").json()["result"]
    for chart in charts:
        existing = next((item for item in existing_charts if item["slice_name"] == chart["slice_name"]), None)
        datasource_id = dataset_ids[chart["dataset"]]
        params = {**chart["params"], "viz_type": chart["viz_type"], "datasource": f"{datasource_id}__table"}
        payload = {
            "slice_name": chart["slice_name"],
            "viz_type": chart["viz_type"],
            "datasource_id": datasource_id,
            "datasource_type": "table",
            "params": json.dumps(params),
            "query_context": json.dumps({"datasource": {"id": datasource_id, "type": "table"}}),
        }
        if existing is None:
            existing = request(session, "POST", "/api/v1/chart/", json=payload).json()
        else:
            request(session, "PUT", f"/api/v1/chart/{existing['id']}", json=payload)
        chart_ids[chart["slice_name"]] = existing["id"]

    title = "ShopNova Executive Overview"
    dashboards = request(session, "GET", "/api/v1/dashboard/?q=(page:0,page_size:100)").json()["result"]
    dashboard = next((item for item in dashboards if item["slug"] == "shopnova-overview"), None)
    dashboard_payload = {
        "dashboard_title": title,
        "slug": "shopnova-overview",
        "published": True,
        "json_metadata": json.dumps({"timed_refresh_immune_slices": []}),
        "position_json": json.dumps(dashboard_position(title, chart_ids)),
        "owners": [],
    }
    if dashboard is None:
        dashboard = request(session, "POST", "/api/v1/dashboard/", json=dashboard_payload).json()
    else:
        request(session, "PUT", f"/api/v1/dashboard/{dashboard['id']}", json=dashboard_payload)
    # Superset renders only charts that are linked to the dashboard.
    for chart_id in chart_ids.values():
        request(session, "PUT", f"/api/v1/chart/{chart_id}", json={"dashboards": [dashboard["id"]]})


if __name__ == "__main__":
    main()

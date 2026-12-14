"""Create the SmartStock dashboard and its four PostgreSQL datasets in Superset."""

import argparse
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from http.cookiejar import CookieJar


ORIGIN = "http://superset:8088"
VIEWS = {
    "sales_overview": ("Ventes quotidiennes et chiffre d’affaires", "event_date"),
    "products": ("Produits, catégories et prix hebdomadaires", "sales_week"),
    "forecast_accuracy": ("Ventes réelles et prédites sur le test", "target_date"),
    "simulated_inventory": ("Stocks simulés et risques de rupture", "forecast_date"),
}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--refresh-connection", action="store_true", help="Update the existing Gold reader credentials")
    config = parser.parse_args()
    client = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(CookieJar()))
    headers = {"Content-Type": "application/json", "Referer": ORIGIN + "/"}

    def api(path, body=None, method=None):
        request = urllib.request.Request(
            ORIGIN + "/api/v1/" + path, headers=headers, method=method,
            data=None if body is None else json.dumps(body).encode(),
        )
        try:
            with client.open(request, timeout=30) as response:
                return json.load(response)
        except urllib.error.HTTPError as error:
            if path.startswith("database/") and body:
                raise RuntimeError(f"Superset {path} returned HTTP {error.code}") from None
            raise RuntimeError(f"Superset {path} returned HTTP {error.code}: {error.read().decode()[:1200]}") from None

    for attempt in range(60):
        try:
            with client.open(ORIGIN + "/health", timeout=4):
                break
        except OSError:
            if attempt == 59:
                raise
            time.sleep(3)

    auth = api("security/login", {
        "username": "admin", "password": os.environ["SMARTSTOCK_SUPERSET_ADMIN_PASSWORD"],
        "provider": "db", "refresh": False,
    })
    headers["Authorization"] = "Bearer " + auth["access_token"]
    headers["X-CSRFToken"] = api("security/csrf_token/")["result"]

    def find(resource, field, value):
        query = urllib.parse.urlencode({"q": json.dumps({"page_size": 100})})
        return next((row for row in api(f"{resource}/?{query}")["result"]
                     if row.get(field) == value), None)

    database = find("database", "database_name", "SmartStock Gold")
    if database is None or config.refresh_connection:
        password = urllib.parse.quote(os.environ["SMARTSTOCK_BI_READER_PASSWORD"], safe="")
        connection = {
            "database_name": "SmartStock Gold", "expose_in_sqllab": True,
            "sqlalchemy_uri": f"postgresql+psycopg2://smartstock_reader:{password}@bi-db:5432/smartstock_bi",
        }
        if database is None:
            database = api("database/", connection)
        else:
            api(f"database/{database['id']}", connection, method="PUT")
    dashboard = find("dashboard", "slug", "smartstock-ai")
    if dashboard is None:
        dashboard = api("dashboard/", {"dashboard_title": "SmartStock AI", "slug": "smartstock-ai", "published": True})

    layout = {"DASHBOARD_VERSION_KEY": "v2", "ROOT_ID": {"id": "ROOT_ID", "type": "ROOT",
              "children": ["GRID_ID"]}, "GRID_ID": {"id": "GRID_ID", "type": "GRID", "children": []}}

    def save_chart(title, dataset, params):
        chart = find("chart", "slice_name", title)
        payload = {
            "slice_name": title, "viz_type": params["viz_type"], "datasource_id": dataset["id"],
            "datasource_type": "table", "dashboards": [dashboard["id"]],
            "params": json.dumps(params, ensure_ascii=False),
        }
        if chart:
            api(f"chart/{chart['id']}", payload, method="PUT")
            return chart
        return api("chart/", payload)

    def append_chart(row_id, chart_id, chart, title, width):
        layout[row_id]["children"].append(chart_id)
        layout[chart_id] = {"id": chart_id, "type": "CHART", "children": [],
                            "parents": ["ROOT_ID", "GRID_ID", row_id],
                            "meta": {"chartId": chart["id"], "width": width, "height": 42, "sliceName": title}}

    for key, (title, date_column) in VIEWS.items():
        dataset = find("dataset", "table_name", key)
        if dataset is None:
            dataset = api("dataset/", {"database": database["id"], "schema": "smartstock", "table_name": key})
        elif key == "simulated_inventory":
            api(f"dataset/{dataset['id']}/refresh", method="PUT")
        details = api(f"dataset/{dataset['id']}")["result"]
        columns = [column["column_name"] for column in details["columns"]]
        params = {
            "datasource": f"{dataset['id']}__table", "viz_type": "table", "query_mode": "raw",
            "all_columns": columns, "row_limit": 100, "order_desc": True,
            "order_by_cols": [json.dumps([date_column, False])], "time_range": "No filter",
        }
        chart = save_chart(title, dataset, params)
        row_id, chart_id = f"ROW-{key}", f"CHART-{key}"
        layout["GRID_ID"]["children"].append(row_id)
        layout[row_id] = {"id": row_id, "type": "ROW", "children": [],
                          "parents": ["ROOT_ID", "GRID_ID"], "meta": {"background": "BACKGROUND_TRANSPARENT"}}
        width = 6 if key in {"sales_overview", "simulated_inventory"} else 12
        append_chart(row_id, chart_id, chart, title, width)
        if key == "sales_overview":
            label = "Chiffre d’affaires couvert par les prix"
            metric = {"expressionType": "SQL", "sqlExpression": "SUM(revenue_known_price)",
                      "label": "Chiffre d’affaires calculable", "optionName": "revenue"}
            kpi = save_chart(label, dataset, {"datasource": params["datasource"], "viz_type": "big_number_total",
                                             "metric": metric, "time_range": "No filter", "subheader": "Période M5"})
            append_chart(row_id, "CHART-revenue", kpi, label, 6)
        if key == "simulated_inventory":
            label = "Répartition des risques simulés"
            pie = save_chart(label, dataset, {"datasource": params["datasource"], "viz_type": "pie",
                                             "groupby": ["risk_level"], "metric": "count", "row_limit": 10,
                                             "show_legend": True, "show_labels": True, "time_range": "No filter"})
            append_chart(row_id, "CHART-risk-distribution", pie, label, 6)
        probe = api("chart/data", {
            "datasource": {"id": dataset["id"], "type": "table"}, "force": True,
            "queries": [{"columns": columns, "metrics": [], "filters": [], "row_limit": 1}],
            "result_format": "json", "result_type": "full",
        })
        if not probe["result"][0]["data"]:
            raise RuntimeError(f"The Superset query for {key} returned no data")
        if key == "simulated_inventory" and "scenario_type" in columns:
            if probe["result"][0]["data"][0]["scenario_type"] == "simulated_what_if":
                print("Superset replenishment fields verified against Gold data")
        print(f"Superset dataset query verified: {key}")
    api(f"dashboard/{dashboard['id']}", {"position_json": json.dumps(layout), "published": True}, method="PUT")
    print("SmartStock AI dashboard published at /superset/dashboard/smartstock-ai/ with four data views.")


if __name__ == "__main__":
    main()

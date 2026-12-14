"""Publish a transactional PostgreSQL read model from the Gold Delta tables."""

import os
from pathlib import Path
import urllib.request

import psycopg
from delta import DeltaTable, configure_spark_with_delta_pip
from psycopg import sql
from pyspark.sql import SparkSession, functions as F


GOLD = Path("/opt/smartstock/data/lakehouse/gold")
TABLES = {
    "daily_sales": ("event_date date, store_id text, item_id text, cat_id text, "
                    "sales_qty bigint, sell_price double precision"),
    "forecast_evaluation": ("target_date date, store_id text, item_id text, "
                            "target_next_day double precision, prediction double precision, model_name text"),
    "stock_risk": ("forecast_date date, store_id text, item_id text, forecast_qty double precision, "
                   "simulated_on_hand bigint, coverage_days double precision, risk_level text, "
                   "lead_days integer, target_coverage_days_after_arrival integer, "
                   "scenario_on_hand bigint, suggested_order bigint, shortage_before_arrival bigint, scenario_type text"),
}
SCENARIO = ("lead_days", "target_coverage_days_after_arrival", "scenario_on_hand", "suggested_order",
            "shortage_before_arrival", "scenario_type")
VIEWS = {
    "sales_overview": """
        SELECT event_date, store_id, sum(sales_qty) AS units,
               sum(sales_qty * sell_price) AS revenue_known_price,
               count(DISTINCT item_id) AS products,
               sum(CASE WHEN sell_price IS NULL THEN sales_qty ELSE 0 END) AS units_without_price
        FROM smartstock.daily_sales GROUP BY event_date, store_id
    """,
    "products": """
        SELECT date_trunc('week', event_date)::date AS sales_week, store_id, item_id, cat_id,
               sum(sales_qty) AS units, avg(sell_price) AS mean_price,
               sum(sales_qty * sell_price) AS revenue_known_price
        FROM smartstock.daily_sales GROUP BY 1, 2, 3, 4
    """,
    "forecast_accuracy": """
        SELECT target_date, store_id, model_name, sum(target_next_day) AS actual,
               sum(prediction) AS predicted, avg(abs(target_next_day - prediction)) AS mae
        FROM smartstock.forecast_evaluation GROUP BY 1, 2, 3
    """,
    "simulated_inventory": """
        SELECT forecast_date, store_id, item_id, forecast_qty, simulated_on_hand, coverage_days, risk_level,
               lead_days, target_coverage_days_after_arrival, scenario_on_hand,
               suggested_order, shortage_before_arrival, scenario_type
        FROM smartstock.stock_risk
    """,
}


def main() -> None:
    spark = configure_spark_with_delta_pip(
        SparkSession.builder.appName("smartstock-publish-bi")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    ).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        before, after = {}, {}
        with psycopg.connect(
            host="bi-db", dbname="smartstock_bi", user="smartstock_publish",
            password=os.environ["SMARTSTOCK_BI_PASSWORD"],
        ) as connection, connection.cursor() as cursor:
            cursor.execute("SELECT pg_advisory_xact_lock(85010808)")
            cursor.execute("CREATE SCHEMA IF NOT EXISTS smartstock")
            cursor.execute("SELECT 1 FROM pg_roles WHERE rolname = 'smartstock_reader'")
            if cursor.fetchone() is None:
                cursor.execute(sql.SQL("CREATE ROLE smartstock_reader LOGIN PASSWORD {}").format(
                    sql.Literal(os.environ["SMARTSTOCK_BI_READER_PASSWORD"])
                ))
            cursor.execute("GRANT USAGE ON SCHEMA smartstock TO smartstock_reader")
            for name, definition in TABLES.items():
                table = sql.Identifier("smartstock", name)
                cursor.execute(sql.SQL("CREATE TABLE IF NOT EXISTS {} ({})").format(table, sql.SQL(definition)))
                fields = [field.strip().split(" ", 1) for field in definition.split(",")]
                cursor.execute(sql.SQL("SELECT count(*) FROM {}").format(table))
                before[name] = cursor.fetchone()[0]
                for column, kind in fields:
                    if column in SCENARIO:
                        cursor.execute(sql.SQL("ALTER TABLE {} ADD COLUMN IF NOT EXISTS {} {}").format(
                            table, sql.Identifier(column), sql.SQL(kind),
                        ))
                frame = spark.read.format("delta").load(str(GOLD / name))
                if name == "stock_risk":
                    scenario_path = str(GOLD / "replenishment_scenarios")
                    if DeltaTable.isDeltaTable(spark, scenario_path):
                        keys = ["forecast_date", "store_id", "item_id"]
                        scenario = spark.read.format("delta").load(scenario_path).select(*keys, *SCENARIO)
                        frame = frame.join(scenario, keys, "left")
                    else:
                        for column in SCENARIO:
                            frame = frame.withColumn(column, F.lit(None))
                frame = frame.select(*(column for column, _ in fields))
                cursor.execute(sql.SQL("TRUNCATE {}").format(table))
                count = 0
                with cursor.copy(sql.SQL("COPY {} FROM STDIN").format(table)) as writer:
                    for row in frame.toLocalIterator():
                        writer.write_row(tuple(row))
                        count += 1
                if not count:
                    raise ValueError(f"Gold table {name} is empty")
                after[name] = count
                print(f"{name}: {count} rows")
            for name, query in VIEWS.items():
                view = sql.Identifier("smartstock", name)
                cursor.execute(sql.SQL("CREATE OR REPLACE VIEW {} AS {}").format(view, sql.SQL(query)))
                cursor.execute(sql.SQL("GRANT SELECT ON {} TO smartstock_reader").format(view))
        run_id = os.getenv("SMARTSTOCK_RUN_ID")
        if run_id:
            from trace_airflow_stage import run_directory, write_json
            view_rows = {}
            with psycopg.connect(host="bi-db", dbname="smartstock_bi", user="smartstock_reader",
                                 password=os.environ["SMARTSTOCK_BI_READER_PASSWORD"]) as reader:
                for name in VIEWS:
                    rows = reader.execute(sql.SQL("SELECT count(*) FROM {}").format(
                        sql.Identifier("smartstock", name),
                    )).fetchone()[0]
                    if not rows:
                        raise ValueError(f"Published Superset view {name} is empty")
                    view_rows[name] = rows
            with urllib.request.urlopen("http://superset:8088/health", timeout=8) as response:
                if response.status != 200:
                    raise RuntimeError("Superset health check failed")
            write_json(run_directory(run_id) / "superset_publication.json",
                       {"run_id": run_id, "table_rows_before": before, "table_rows_after": after,
                        "reader_view_rows": view_rows, "superset_health": "ok"})
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

"""Replay a small ordered set of Bronze M5 rows as committed PostgreSQL inserts."""

from __future__ import annotations

import os
import time
from datetime import timedelta
from datetime import date, datetime

import psycopg
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession


def main() -> None:
    count = int(os.getenv("REPLAY_EVENTS", "20"))
    delay = float(os.getenv("REPLAY_DELAY_SECONDS", "1"))
    if count < 1 or delay < 0:
        raise ValueError("REPLAY_EVENTS must be positive and REPLAY_DELAY_SECONDS non-negative")

    spark = configure_spark_with_delta_pip(
        SparkSession.builder.appName("smartstock-m5-cdc-replay")
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.jars.ivy", os.getenv("SPARK_JARS_IVY", "/tmp/spark-home/.ivy2.5.2/cache"))
    ).getOrCreate()
    try:
        path = "/opt/smartstock/data/lakehouse/bronze/batch_sales"
        rows = (
            spark.read.format("delta")
            .load(path)
            .select("event_id", "event_date", "store_id", "item_id", "sales_qty", "sell_price", "event_time")
            .orderBy("event_date", "store_id", "item_id")
            .limit(count)
            .collect()
        )
    finally:
        spark.stop()

    if not rows:
        raise RuntimeError("No Bronze batch rows found; run the M5 ingestion job first")

    conn_args = {
        "host": os.getenv("POSTGRES_HOST", "localhost"),
        "port": int(os.getenv("POSTGRES_PORT", "5432")),
        "dbname": os.getenv("POSTGRES_DB", "smartstock_source"),
        "user": os.environ["POSTGRES_APP_USER"],
        "password": os.environ["POSTGRES_APP_PASSWORD"],
    }
    statement = """
        INSERT INTO public.sales_events
            (event_id, event_date, store_id, item_id, sales_qty, sell_price, source, event_time)
        VALUES (%s, %s, %s, %s, %s, %s, 'm5_replay', %s)
        ON CONFLICT (event_id) DO UPDATE SET
            sales_qty = EXCLUDED.sales_qty,
            sell_price = EXCLUDED.sell_price,
            source = EXCLUDED.source,
            event_time = EXCLUDED.event_time
    """
    with psycopg.connect(**conn_args) as connection:
        with connection.cursor() as cursor:
            for index, row in enumerate(rows, start=1):
                event_date = row.event_date.isoformat() if isinstance(row.event_date, date) else str(row.event_date)
                event_time = (
                    row.event_time.isoformat(sep=" ")
                    if isinstance(row.event_time, datetime)
                    else str(row.event_time)
                )
                cursor.execute(
                    statement,
                    (
                        row.event_id,
                        event_date,
                        row.store_id,
                        row.item_id,
                        int(row.sales_qty),
                        row.sell_price,
                        event_time,
                    ),
                )
                connection.commit()
                print(f"Committed replay event {index}/{len(rows)}: {row.event_date} {row.store_id} {row.item_id}")
                if delay and index < len(rows):
                    time.sleep(delay)

            if os.getenv("REPLAY_INJECT_INVALID", "false").lower() in {"1", "true", "yes"}:
                first = rows[0]
                bad_date = first.event_date + timedelta(days=1)
                bad_time = first.event_time + timedelta(days=1)
                cursor.execute(
                    statement,
                    (
                        "demo-invalid-negative-quantity",
                        bad_date.isoformat(),
                        first.store_id,
                        "DEMO_INVALID_ITEM",
                        -1,
                        None,
                        bad_time.isoformat(sep=" ") if isinstance(bad_time, datetime) else str(bad_time),
                    ),
                )
                connection.commit()
                print("Committed a marked synthetic invalid row for the quality/quarantine demonstration")


if __name__ == "__main__":
    main()

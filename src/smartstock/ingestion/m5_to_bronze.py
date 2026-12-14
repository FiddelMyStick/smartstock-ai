"""Load a bounded M5 sample and write a long-form Bronze Delta table.

Run through spark-submit in the Spark image. Raw M5 files remain outside Git.
"""

from __future__ import annotations

import argparse
import csv
import os
from itertools import islice
from pathlib import Path

from delta import DeltaTable, configure_spark_with_delta_pip
from pyspark.sql import SparkSession, functions as F


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-dir", default="/opt/smartstock/data/raw/m5")
    parser.add_argument("--output-dir", default="/opt/smartstock/data/lakehouse")
    parser.add_argument("--limit-series", type=int, default=int(os.getenv("SMARTSTOCK_LIMIT_SERIES", "100")))
    parser.add_argument("--master", default=os.getenv("SPARK_MASTER", "local[*]"))
    return parser.parse_args()


def make_spark(master: str) -> SparkSession:
    builder = (
        SparkSession.builder.appName("smartstock-m5-to-bronze")
        .master(master)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.jars.ivy", os.getenv("SPARK_JARS_IVY", "/tmp/spark-home/.ivy2.5.2/cache"))
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "8"))
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


def main() -> None:
    args = parse_args()
    if args.limit_series < 1:
        raise ValueError("--limit-series must be at least 1")

    source = Path(args.input_dir)
    sales_path = source / "sales_train_validation.csv"
    calendar_path = source / "calendar.csv"
    prices_path = source / "sell_prices.csv"
    missing = [str(path) for path in (sales_path, calendar_path, prices_path) if not path.is_file()]
    if missing:
        raise FileNotFoundError("Missing M5 input file(s): " + ", ".join(missing))

    spark = make_spark(args.master)
    try:
        sales_wide = spark.read.option("header", True).option("inferSchema", True).csv(str(sales_path))
        identifiers = ["id", "item_id", "dept_id", "cat_id", "store_id", "state_id"]
        day_columns = sorted(
            (name for name in sales_wide.columns if name.startswith("d_") and name[2:].isdigit()),
            key=lambda name: int(name[2:]),
        )
        if not day_columns:
            raise ValueError("No M5 day columns (d_1, d_2, ...) found")

        # Pin the original demo's first rows in source-file order before Spark partitions the CSV.
        with sales_path.open(newline="", encoding="utf-8-sig") as file:
            keys = [(row["store_id"], row["item_id"])
                    for row in islice(csv.DictReader(file), args.limit_series)]
        if not keys or len(keys) != len(set(keys)):
            raise ValueError("The selected M5 series must be nonempty and have unique keys")
        scope = spark.createDataFrame(keys, ["store_id", "item_id"])
        bounded = sales_wide.select(*identifiers, *day_columns).join(scope, ["store_id", "item_id"], "inner")
        long_sales = bounded.unpivot(
            ids=identifiers,
            values=day_columns,
            variableColumnName="d",
            valueColumnName="sales_qty",
        )

        calendar = (
            spark.read.option("header", True).option("inferSchema", True).csv(str(calendar_path))
            .select(
                "d",
                F.to_date("date").alias("event_date"),
                "wm_yr_wk",
                "wday",
                "month",
                "year",
                "event_name_1",
                "event_type_1",
                "event_name_2",
                "event_type_2",
            )
        )
        prices = (
            spark.read.option("header", True).option("inferSchema", True).csv(str(prices_path))
            .select("store_id", "item_id", "wm_yr_wk", F.col("sell_price").cast("double"))
        )
        bronze = (
            long_sales.join(calendar, "d", "left")
            .join(prices, ["store_id", "item_id", "wm_yr_wk"], "left")
            .withColumn("sales_qty", F.col("sales_qty").cast("long"))
            .withColumn("source", F.lit("m5_batch"))
            .withColumn("event_time", F.to_timestamp("event_date"))
            .withColumn("ingested_at", F.current_timestamp())
            .withColumn(
                "event_id",
                F.sha2(
                    F.concat_ws("|", "event_date", "store_id", "item_id"),
                    256,
                ),
            )
            .select(
                "event_id",
                "event_date",
                "store_id",
                "item_id",
                "dept_id",
                "cat_id",
                "state_id",
                "sales_qty",
                "sell_price",
                "wday",
                "month",
                "year",
                "event_name_1",
                "event_type_1",
                "event_name_2",
                "event_type_2",
                "source",
                "event_time",
                "ingested_at",
            )
        )

        output = Path(args.output_dir) / "bronze" / "batch_sales"
        if DeltaTable.isDeltaTable(spark, str(output)):
            existing_scope = {(row.store_id, row.item_id) for row in spark.read.format("delta")
                              .load(str(output)).select("store_id", "item_id").distinct().collect()}
            if existing_scope != set(keys):
                raise ValueError("The requested series differ from the existing Bronze scope; use a separate output directory")
            (
                DeltaTable.forPath(spark, str(output))
                .alias("target")
                .merge(bronze.alias("source"), "target.event_id = source.event_id")
                .whenMatchedUpdateAll()
                .whenNotMatchedInsertAll()
                .execute()
            )
        else:
            bronze.write.format("delta").mode("overwrite").save(str(output))
        print(f"Wrote bounded M5 sample to {output}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

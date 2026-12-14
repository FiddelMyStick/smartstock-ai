"""Build reproducible Gold facts, dimensions, and time-safe forecast features."""

from __future__ import annotations

import argparse
import os
from pathlib import Path

from delta import DeltaTable, configure_spark_with_delta_pip
from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.window import Window


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lakehouse-dir", default="/opt/smartstock/data/lakehouse")
    parser.add_argument("--master", default=os.getenv("SPARK_MASTER", "local[*]"))
    parser.add_argument("--stage", choices=["all", "warehouse", "features"], default="all")
    return parser.parse_args()


def write_delta(frame: DataFrame, path: Path) -> None:
    writer = frame.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    writer.save(str(path))


def build_features(daily: DataFrame, root: Path) -> None:
    series = Window.partitionBy("store_id", "item_id").orderBy("event_date")
    features = (
        daily.withColumn("lag_7", F.lag("sales_qty", 7).over(series))
        .withColumn("lag_28", F.lag("sales_qty", 28).over(series))
        .withColumn("rolling_mean_7", F.avg("sales_qty").over(series.rowsBetween(-7, -1)))
        .withColumn("rolling_mean_28", F.avg("sales_qty").over(series.rowsBetween(-28, -1)))
        .withColumn("price_change_7", F.col("sell_price") - F.lag("sell_price", 7).over(series))
        .withColumn("seasonal_naive_next_day", F.lag("sales_qty", 6).over(series))
        .withColumn("target_date", F.date_add("event_date", 1))
        .withColumn("target_next_day", F.when(F.lead("event_date").over(series) == F.col("target_date"),
                                             F.lead("sales_qty").over(series)))
    )
    write_delta(features, root / "gold" / "forecast_features")
    print(f"Gold feature rows with a complete 28-day history: {features.filter(F.col('lag_28').isNotNull()).count()}")


def main() -> None:
    args = parse_args()
    root = Path(args.lakehouse_dir)
    silver_path = str(root / "silver" / "sales")

    builder = (
        SparkSession.builder.appName("smartstock-build-gold")
        .master(args.master)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.jars.ivy", os.getenv("SPARK_JARS_IVY", "/tmp/spark-home/.ivy2.5.2/cache"))
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "8"))
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    try:
        if args.stage == "features":
            build_features(spark.read.format("delta").load(str(root / "gold" / "daily_sales")), root)
            return
        if not DeltaTable.isDeltaTable(spark, silver_path):
            raise FileNotFoundError(f"Silver Delta table not found: {silver_path}")
        sales = spark.read.format("delta").load(silver_path)
        daily = (
            sales.groupBy("event_date", "store_id", "item_id", "dept_id", "cat_id", "state_id")
            .agg(
                F.sum("sales_qty").cast("long").alias("sales_qty"),
                F.avg("sell_price").alias("sell_price"),
                F.max("wday").cast("int").alias("wday"),
                F.month("event_date").alias("month"),
                F.year("event_date").alias("year"),
                F.max("event_name_1").alias("event_name_1"),
                F.max("event_type_1").alias("event_type_1"),
                F.max("event_name_2").alias("event_name_2"),
                F.max("event_type_2").alias("event_type_2"),
            )
        )
        product_dim = daily.select("item_id", "dept_id", "cat_id").dropDuplicates(["item_id"])
        store_dim = daily.select("store_id", "state_id").dropDuplicates(["store_id"])
        category_dim = daily.select("cat_id").where(F.col("cat_id").isNotNull()).distinct()
        calendar_dim = daily.select(
            "event_date", "wday", "month", "year", "event_name_1", "event_type_1",
            "event_name_2", "event_type_2",
        ).dropDuplicates(["event_date"])

        daily.createOrReplaceTempView("smartstock_daily")
        cube = spark.sql("""
            SELECT event_date, store_id, cat_id, grouping_id() AS aggregation_level,
                   sum(sales_qty) AS units,
                   sum(sales_qty * sell_price) AS revenue_known_price,
                   sum(CASE WHEN sell_price IS NULL THEN sales_qty ELSE 0 END) AS units_missing_price
            FROM smartstock_daily
            GROUP BY CUBE (event_date, store_id, cat_id)
        """)
        paths = {
            "daily_sales": daily,
            "sales_cube": cube,
            "dim_product": product_dim,
            "dim_store": store_dim,
            "dim_category": category_dim,
            "dim_calendar": calendar_dim,
        }
        for name, frame in paths.items():
            output_path = root / "gold" / name
            write_delta(frame, output_path)
            print(f"Wrote Gold {name}: {output_path}")
        print(f"Gold daily facts: {daily.count()}")
        if args.stage == "all":
            build_features(daily, root)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

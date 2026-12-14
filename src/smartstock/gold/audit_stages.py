"""Audit Bronze coverage and Silver reconciliation before publishing Gold."""

import argparse
import json
import os
from pathlib import Path

from delta import DeltaTable, configure_spark_with_delta_pip
from pyspark.sql import SparkSession, functions as F


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=["bronze", "reconciliation"])
    parser.add_argument("--lakehouse-dir", type=Path, default=Path("/opt/smartstock/data/lakehouse"))
    args = parser.parse_args()
    spark = configure_spark_with_delta_pip(
        SparkSession.builder.appName(f"smartstock-audit-{args.phase}")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    ).getOrCreate()
    try:
        root = args.lakehouse_dir
        batch = spark.read.format("delta").load(str(root / "bronze" / "batch_sales"))
        source = batch if args.phase == "bronze" else spark.read.format("delta").load(str(root / "silver" / "sales"))
        counts = source.agg(
            F.count("*").alias("rows"), F.countDistinct("event_id").alias("unique_keys"),
            F.countDistinct("cat_id").alias("categories"), F.countDistinct("store_id").alias("stores"),
            F.countDistinct("event_date").alias("dates"), F.countDistinct("store_id", "item_id").alias("series"),
            F.min("event_date").alias("first_date"), F.max("event_date").alias("last_date"),
            F.sum(F.when(F.col("sell_price").isNull(), 1).otherwise(0)).alias("missing_price_rows"),
        ).first().asDict()
        counts["missing_price_rate"] = counts["missing_price_rows"] / counts["rows"]
        if counts["rows"] != counts["unique_keys"]:
            raise ValueError(f"{args.phase}: duplicate business keys")
        evidence = {"phase": args.phase, "airflow_run_id": os.getenv("SMARTSTOCK_RUN_ID"), **counts}
        if args.phase == "reconciliation":
            stream_path = str(root / "bronze" / "stream_sales")
            if DeltaTable.isDeltaTable(spark, stream_path):
                stream = spark.read.format("delta").load(stream_path)
                overlap = stream.select("event_id").join(batch.select("event_id"), "event_id", "left_semi").count()
                evidence["stream_rows"] = stream.count()
                evidence["batch_stream_overlap"] = overlap
            evidence["quality"] = json.loads((root / "reports" / "bronze_quality_latest.json").read_text())["invalid_rows"]
        reports = root / "reports"
        reports.mkdir(parents=True, exist_ok=True)
        target = reports / f"audit_{args.phase}_latest.json"
        target.write_text(json.dumps(evidence, indent=2, default=str) + "\n", encoding="utf-8")
        print(json.dumps(evidence, default=str))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

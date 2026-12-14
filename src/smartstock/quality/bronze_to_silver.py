"""Validate Bronze sales with GX, quarantine invalid rows, and publish Silver."""

from __future__ import annotations

import argparse
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import great_expectations as gx
import great_expectations.expectations as gxe
from delta import DeltaTable, configure_spark_with_delta_pip
from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.window import Window


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lakehouse-dir", default="/opt/smartstock/data/lakehouse")
    parser.add_argument("--master", default=os.getenv("SPARK_MASTER", "local[*]"))
    parser.add_argument("--max-invalid-rows", type=int, default=int(os.getenv("SMARTSTOCK_MAX_INVALID_ROWS", "-1")))
    return parser.parse_args()


def validate_with_gx(data: DataFrame) -> dict:
    context = gx.get_context(mode="ephemeral")
    source = context.data_sources.add_spark(name="smartstock_spark")
    asset = source.add_dataframe_asset(name="bronze_sales")
    batch_definition = asset.add_batch_definition_whole_dataframe("bronze_sales_batch")

    suite = gx.ExpectationSuite(name="bronze_sales_quality")
    suite.add_expectation(gxe.ExpectColumnValuesToNotBeNull(column="event_id"))
    suite.add_expectation(gxe.ExpectColumnValuesToBeUnique(column="event_id"))
    suite.add_expectation(gxe.ExpectColumnValuesToNotBeNull(column="event_date"))
    suite.add_expectation(gxe.ExpectColumnValuesToNotBeNull(column="store_id"))
    suite.add_expectation(gxe.ExpectColumnValuesToNotBeNull(column="item_id"))
    suite.add_expectation(gxe.ExpectColumnValuesToNotBeNull(column="sales_qty"))
    suite.add_expectation(
        gxe.ExpectColumnValuesToBeBetween(column="sell_price", min_value=0, strict_min=True)
    )
    suite.add_expectation(
        gxe.ExpectColumnValuesToBeBetween(column="sales_qty", min_value=0, max_value=50000)
    )
    context.suites.add(suite)
    validation = gx.ValidationDefinition(
        data=batch_definition,
        suite=suite,
        name="validate_bronze_sales",
    )
    validation = context.validation_definitions.add(validation)
    result = validation.run(batch_parameters={"dataframe": data})
    return result.to_json_dict()


def merge_by_id(data: DataFrame, path: str, key: str) -> None:
    if data.isEmpty():
        return
    if DeltaTable.isDeltaTable(data.sparkSession, path):
        condition = f"target.{key} = source.{key}"
        if key == "quarantine_id":
            # Reconcile old quarantine rows whose ID included the ingestion timestamp.
            event_fields = ("event_id", "event_date", "item_id", "store_id", "sales_qty", "sell_price")
            same_event = " AND ".join(f"target.{field} <=> source.{field}" for field in event_fields)
            condition = f"{condition} OR ({same_event})"
        (
            DeltaTable.forPath(data.sparkSession, path)
            .alias("target")
            .merge(data.alias("source"), condition)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        data.write.format("delta").mode("append").save(path)


def main() -> None:
    started = time.monotonic()
    args = parse_args()
    lakehouse = Path(args.lakehouse_dir)
    batch_path = str(lakehouse / "bronze" / "batch_sales")
    stream_path = str(lakehouse / "bronze" / "stream_sales")
    spark = configure_spark_with_delta_pip(
        SparkSession.builder.appName("smartstock-bronze-to-silver")
        .master(args.master)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.jars.ivy", os.getenv("SPARK_JARS_IVY", "/tmp/spark-home/.ivy2.5.2/cache"))
    ).getOrCreate()
    try:
        bronze_paths = [
            path for path in (batch_path, stream_path) if DeltaTable.isDeltaTable(spark, path)
        ]
        if not bronze_paths:
            raise FileNotFoundError("No batch or streaming Bronze Delta table is available")
        bronze_frames = []
        for path in bronze_paths:
            frame = spark.read.format("delta").load(path)
            # The stream Bronze preserves source-shaped weekday labels (e.g. "Sat"),
            # while M5 batch uses its own 1..7 calendar index. Canonicalize in Silver.
            frame = frame.withColumn(
                "wday",
                (F.pmod(F.dayofweek("event_date"), F.lit(7)) + F.lit(1)).cast("int"),
            )
            bronze_frames.append(frame)
        bronze = bronze_frames[0]
        for frame in bronze_frames[1:]:
            bronze = bronze.unionByName(frame)
        if batch_path in bronze_paths:
            reference = spark.read.format("delta").load(batch_path)
            products = reference.select("item_id").distinct().withColumn("_known_product", F.lit(True))
            stores = reference.select("store_id").distinct().withColumn("_known_store", F.lit(True))
            bronze = bronze.join(products, "item_id", "left").join(stores, "store_id", "left")
        else:
            bronze = bronze.withColumn("_known_product", F.lit(True)).withColumn("_known_store", F.lit(True))

        # Prefer the enriched M5 batch record when its replayed counterpart is also present.
        bronze = (
            bronze.withColumn("_source_rank", F.when(F.col("source") == "m5_batch", 0).otherwise(1))
            .withColumn(
                "_row_num",
                F.row_number().over(
                    Window.partitionBy("event_id").orderBy(
                        F.col("_source_rank"), F.col("ingested_at").desc()
                    )
                ),
            )
            .filter(F.col("_row_num") == 1)
            .drop("_source_rank", "_row_num")
        )
        checks = [
            (F.col("event_id").isNull() | (F.trim("event_id") == ""), "missing_event_id"),
            (F.col("event_date").isNull(), "invalid_event_date"),
            (F.col("store_id").isNull() | (F.trim("store_id") == ""), "missing_store_id"),
            (F.col("item_id").isNull() | (F.trim("item_id") == ""), "missing_item_id"),
            (F.col("sales_qty").isNull() | (F.col("sales_qty") < 0), "invalid_sales_qty"),
            (F.col("_known_product").isNull(), "unknown_product_in_batch_scope"),
            (F.col("_known_store").isNull(), "unknown_store_in_batch_scope"),
            (
                F.col("sell_price").isNotNull() & (F.col("sell_price") <= 0),
                "invalid_sell_price",
            ),
        ]
        invalid_condition = checks[0][0]
        for condition, _ in checks[1:]:
            invalid_condition = invalid_condition | condition
        reasons = F.concat_ws(";", *[F.when(condition, F.lit(name)) for condition, name in checks])
        invalid = (
            bronze.filter(invalid_condition)
            .withColumn("quality_errors", reasons)
            .drop("_known_product", "_known_store")
            .withColumn("quarantined_at", F.current_timestamp())
            .withColumn("quarantine_id", F.sha2(F.to_json(F.struct(
                "event_id", "event_date", "item_id", "store_id", "sales_qty", "sell_price", "quality_errors",
            )), 256))
        )
        valid = bronze.filter(~invalid_condition).drop("_known_product", "_known_store").dropDuplicates(["event_id"])

        validation_report = validate_with_gx(bronze)
        if valid.isEmpty():
            raise ValueError("Quality gate: no valid sales remain after validation")
        quarantine_path = str(lakehouse / "quarantine" / "sales")
        silver_path = str(lakehouse / "silver" / "sales")
        merge_by_id(invalid, quarantine_path, "quarantine_id")
        report_dir = lakehouse / "reports"
        report_dir.mkdir(parents=True, exist_ok=True)
        invalid_count = invalid.count()
        valid_count = valid.count()
        if 0 <= args.max_invalid_rows < invalid_count:
            rejected = report_dir / "bronze_quality_rejected_latest.json"
            rejected.write_text(json.dumps({
                "airflow_run_id": os.getenv("SMARTSTOCK_RUN_ID"), "invalid_rows": invalid_count,
                "valid_rows_withheld": valid_count, "max_invalid_rows": args.max_invalid_rows,
                "quarantine_path": quarantine_path,
            }, indent=2) + "\n", encoding="utf-8")
            raise ValueError(f"Quality gate: {invalid_count} invalid rows exceed {args.max_invalid_rows}")
        merge_by_id(valid, silver_path, "event_id")

        report = {
            "run_at_utc": datetime.now(timezone.utc).isoformat(),
            "bronze_paths": bronze_paths,
            "validation": validation_report,
            "invalid_rows": invalid_count,
            "silver_rows": valid_count,
            "duration_seconds": round(time.monotonic() - started, 3),
            "quarantine_path": quarantine_path,
            "silver_path": silver_path,
        }
        report_path = report_dir / "bronze_quality_latest.json"
        report_path.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
        print(f"GX success: {validation_report.get('success')}; report: {report_path}")
        print(f"Silver: {silver_path}; quarantine: {quarantine_path}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

"""Publish an explicitly simulated replenishment scenario per forecast series."""

import argparse
import json
import os
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession, functions as F


def publish_inventory(spark, root, scenarios):
    products = [row.asDict() for row in scenarios.select(
        "forecast_date", "store_id", "item_id", "cat_id", "forecast_qty", "risk_level",
        "scenario_on_hand", "scenario_on_order", "lead_days", "target_coverage_days_after_arrival",
    ).orderBy("store_id", "item_id").toLocalIterator()]
    by_series = {(row["store_id"], row["item_id"]): row for row in products}
    if not products:
        raise ValueError("No published replenishment scenario to show in the inventory dashboard")
    forecast_date = max(row["forecast_date"] for row in products)
    history = defaultdict(list)
    recent = (
        spark.read.format("delta").load(str(root / "gold" / "daily_sales"))
        .where((F.col("event_date") >= F.lit(forecast_date - timedelta(days=56)))
               & (F.col("event_date") < F.lit(forecast_date)))
        .select("store_id", "item_id", "event_date", "sales_qty")
        .orderBy("store_id", "item_id", "event_date")
    )
    for row in recent.toLocalIterator():
        key = (row["store_id"], row["item_id"])
        if key in by_series:
            history[key].append([str(row["event_date"]), row["sales_qty"]])
    for key, product in by_series.items():
        product["history"] = history[key]
    evidence = {"generated_at_utc": datetime.now(timezone.utc).isoformat(),
                "scenario_type": "simulated_what_if", "products": products}
    report_dir = root / "reports"
    report_dir.mkdir(parents=True, exist_ok=True)
    target = report_dir / "inventory_latest.json"
    temporary = target.with_suffix(".tmp")
    temporary.write_text(json.dumps(evidence, default=str, allow_nan=False), encoding="utf-8")
    temporary.replace(target)
    print(f"Published inventory dashboard source for {len(products)} product–store pairs")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lakehouse-dir", type=Path, default=Path("/opt/smartstock/data/lakehouse"))
    parser.add_argument("--lead-days", type=int, default=int(os.getenv("SMARTSTOCK_LEAD_DAYS", "2")))
    parser.add_argument("--target-days", type=int, default=int(os.getenv("SMARTSTOCK_TARGET_DAYS", "7")))
    parser.add_argument("--on-hand", type=int)
    parser.add_argument("--on-order", type=int, default=0)
    parser.add_argument("--publish-only", action="store_true", help="Rebuild the dashboard from existing Gold outputs")
    config = parser.parse_args()
    if min(config.lead_days, config.target_days, config.on_order, config.on_hand or 0) < 0:
        raise ValueError("Scenario quantities and durations must be non-negative")
    spark = configure_spark_with_delta_pip(
        SparkSession.builder.appName("smartstock-simulated-replenishment")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    ).getOrCreate()
    try:
        root = config.lakehouse_dir
        if config.publish_only:
            publish_inventory(spark, root, spark.read.format("delta").load(str(root / "gold" / "replenishment_scenarios")))
            return
        risk = spark.read.format("delta").load(str(root / "gold" / "stock_risk"))
        available = F.col("simulated_on_hand") if config.on_hand is None else F.lit(config.on_hand)
        scenarios = (
            risk.withColumn("scenario_on_hand", available.cast("long"))
            .withColumn("scenario_on_order", F.lit(config.on_order))
            .withColumn("lead_days", F.lit(config.lead_days))
            .withColumn("target_coverage_days_after_arrival", F.lit(config.target_days))
            .withColumn("expected_lead_demand", F.ceil(F.col("forecast_qty") * F.col("lead_days")))
            .withColumn("target_inventory", F.ceil(F.col("forecast_qty") * (config.lead_days + config.target_days)))
            .withColumn("suggested_order", F.greatest(
                F.lit(0), F.col("target_inventory") - F.col("scenario_on_hand") - F.col("scenario_on_order"),
            ))
            .withColumn("shortage_before_arrival", F.greatest(F.lit(0), F.col("expected_lead_demand") - F.col("scenario_on_hand")))
            .withColumn("scenario_type", F.lit("simulated_what_if"))
        )
        scenarios.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
            str(root / "gold" / "replenishment_scenarios")
        )
        stats = scenarios.agg(F.count("*").alias("series"), F.sum("suggested_order").alias("suggested_units"),
                              F.sum(F.when(F.col("shortage_before_arrival") > 0, 1).otherwise(0))
                              .alias("shortages_before_arrival")).first().asDict()
        example = scenarios.orderBy(F.desc("shortage_before_arrival"), F.desc("suggested_order"),
                                    "store_id", "item_id").first()
        report = {"scenario_type": "simulated_what_if", "lead_days": config.lead_days,
                  "target_days_after_arrival": config.target_days, "on_hand_override": config.on_hand,
                  "on_order_per_series": config.on_order, **stats, "example": example.asDict() if example else None}
        target = root / "reports" / "replenishment_latest.json"
        target.parent.mkdir(parents=True, exist_ok=True)
        pending = target.with_suffix(".tmp")
        pending.write_text(json.dumps(report, indent=2, default=str) + "\n", encoding="utf-8")
        pending.replace(target)
        print(json.dumps(report, default=str))
        publish_inventory(spark, root, scenarios)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

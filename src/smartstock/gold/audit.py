"""Check the published warehouse and emit a machine-readable run manifest."""

import hashlib
import json
import os
from datetime import datetime, timezone
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession, functions as F


def main() -> None:
    root = Path("/opt/smartstock/data/lakehouse")
    reports = root / "reports"
    spark = configure_spark_with_delta_pip(
        SparkSession.builder.appName("smartstock-audit")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    ).getOrCreate()
    try:
        silver = spark.read.format("delta").load(str(root / "silver" / "sales"))
        summary = silver.agg(
            F.count("*").alias("silver_rows"), F.countDistinct("event_id").alias("unique_events"),
            F.sum("sales_qty").alias("units"), F.countDistinct("store_id", "item_id").alias("series"),
        ).first().asDict()
        if summary["silver_rows"] != summary["unique_events"]:
            raise ValueError("Silver contains repeated event IDs")
        cube = spark.read.format("delta").load(str(root / "gold" / "sales_cube"))
        total = cube.where(F.col("aggregation_level") == 7).select("units").first()
        if total is None or total["units"] != summary["units"]:
            raise ValueError("Gold cube total differs from Silver")
        forecast = spark.read.format("delta").load(str(root / "gold" / "forecast_next_day"))
        forecast_rows = forecast.count()
        if forecast_rows != summary["series"]:
            raise ValueError("Published forecast does not cover all Silver series")
        risk = spark.read.format("delta").load(str(root / "gold" / "stock_risk"))
        risk_counts = {row["risk_level"]: row["count"] for row in risk.groupBy("risk_level").count().collect()}
        if sum(risk_counts.values()) != forecast_rows:
            raise ValueError("Simulated risk report does not cover all forecast rows")
        quality = json.loads((reports / "bronze_quality_latest.json").read_text())
        metrics = json.loads((reports / "forecast_metrics_latest.json").read_text())
        scope = sorted((row["store_id"], row["item_id"]) for row in
                       silver.select("store_id", "item_id").distinct().collect())
        raw = Path("/opt/smartstock/data/raw/m5")
        sources = {}
        for name in ("sales_train_validation.csv", "calendar.csv", "sell_prices.csv"):
            digest = hashlib.sha256()
            with (raw / name).open("rb") as file:
                for block in iter(lambda: file.read(1024 * 1024), b""):
                    digest.update(block)
            sources[name] = digest.hexdigest()
        code = Path(__file__).resolve().parents[2]
        script_digests = {str(path.relative_to(code)): hashlib.sha256(path.read_bytes()).hexdigest()
                          for path in sorted(code.rglob("*.py"))}
        manifest = {
            "run_at_utc": datetime.now(timezone.utc).isoformat(),
            "airflow_run_id": os.getenv("SMARTSTOCK_RUN_ID"),
            **summary,
            "invalid_rows": quality["invalid_rows"],
            "forecast_rows": forecast_rows,
            "stock_is_simulated": True,
            "risk_counts": risk_counts,
            "selected_model": metrics["selected_model"],
            "model_run_id": metrics["model_run_id"],
            "mlflow_model_artifact": f"runs:/{metrics['model_run_id']}/spark_model",
            "source_sha256": sources,
            "code_revision": os.getenv("SMARTSTOCK_CODE_REVISION", "unavailable"),
            "source_code_sha256": script_digests,
            "scope_stores": sorted({store for store, _ in scope}),
            "scope_item_store_sha256": hashlib.sha256(json.dumps(scope).encode()).hexdigest(),
            "training_cutoff": metrics["test_end"],
            "selection_metric": "validation_mae",
            "held_out_mae": metrics["metrics"][metrics["selected_model"]]["mae"],
            "forecast_date": str(forecast.agg(F.min("forecast_date")).first()[0]),
        }
        output = reports / "pipeline_audit_latest.json"
        temporary = output.with_suffix(".tmp")
        temporary.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
        temporary.replace(output)
        print(json.dumps(manifest))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

"""Train time-split M5 demand models, track them in MLflow, and score next day."""

from __future__ import annotations

import argparse
import json
import os
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

import mlflow
from delta import DeltaTable, configure_spark_with_delta_pip
from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression, RandomForestRegressor
from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.window import Window


FEATURES = [
    "sales_qty", "lag_7", "lag_28", "rolling_mean_7", "rolling_mean_28",
    "sell_price", "price_change_7", "wday", "month",
]
LABEL = "target_next_day"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lakehouse-dir", default="/opt/smartstock/data/lakehouse")
    parser.add_argument("--master", default=os.getenv("SPARK_MASTER", "local[*]"))
    parser.add_argument("--test-days", type=int, default=28)
    parser.add_argument("--validation-days", type=int, default=28)
    return parser.parse_args()


def overwrite_delta(frame: DataFrame, path: Path) -> None:
    frame.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(str(path))


def metrics(frame: DataFrame) -> dict[str, float]:
    evaluator = RegressionEvaluator(labelCol=LABEL, predictionCol="prediction")
    values = {
        "mae": evaluator.setMetricName("mae").evaluate(frame),
        "rmse": evaluator.setMetricName("rmse").evaluate(frame),
    }
    totals = frame.agg(
        F.sum(F.abs(F.col(LABEL) - F.col("prediction"))).alias("abs_error"),
        F.sum(F.abs(F.col(LABEL))).alias("actual_total"),
    ).first()
    values["wape"] = float(totals["abs_error"] / max(float(totals["actual_total"]), 1.0))
    return values


def main() -> None:
    args = parse_args()
    if min(args.test_days, args.validation_days) < 7:
        raise ValueError("Validation and test must each span at least seven days")
    root = Path(args.lakehouse_dir)
    feature_path = str(root / "gold" / "forecast_features")

    builder = (
        SparkSession.builder.appName("smartstock-train-forecast")
        .master(args.master)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.jars.ivy", os.getenv("SPARK_JARS_IVY", "/tmp/spark-home/.ivy2.5.2/cache"))
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "8"))
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    try:
        if not DeltaTable.isDeltaTable(spark, feature_path):
            raise FileNotFoundError(f"Gold forecast feature table not found: {feature_path}")
        data = spark.read.format("delta").load(feature_path).filter(F.col("lag_28").isNotNull())
        if "seasonal_naive_next_day" not in data.columns:
            window = Window.partitionBy("store_id", "item_id").orderBy("event_date")
            original = spark.read.format("delta").load(feature_path)
            data = original.withColumn("seasonal_naive_next_day", F.lag("sales_qty", 6).over(window))
            data = data.withColumn("target_date", F.date_add("event_date", 1))
            data = data.filter(F.col("lag_28").isNotNull())
        eligible = data.filter(F.col(LABEL).isNotNull()).na.fill(
            {"sell_price": 0.0, "price_change_7": 0.0}
        )
        latest_labeled_date = eligible.agg(F.max("target_date").alias("max_date")).first()["max_date"]
        if latest_labeled_date is None:
            raise ValueError("No labeled forecast rows are available")
        test_start_date = latest_labeled_date - timedelta(days=args.test_days - 1)
        validation_start = test_start_date - timedelta(days=args.validation_days)
        train = eligible.filter(F.col("target_date") < F.lit(validation_start)).cache()
        validation = eligible.filter(
            (F.col("target_date") >= F.lit(validation_start))
            & (F.col("target_date") < F.lit(test_start_date))
        ).cache()
        test = eligible.filter(F.col("target_date") >= F.lit(test_start_date)).cache()
        split_counts = {name: frame.count() for name, frame in
                        (("train", train), ("validation", validation), ("test", test))}
        if not all(split_counts.values()):
            raise ValueError("Chronological train/validation/test requires three nonempty partitions")
        split_params = {
            "train_start": str(train.agg(F.min("target_date")).first()[0]),
            "train_end": str(validation_start - timedelta(days=1)),
            "validation_start": str(validation_start),
            "validation_end": str(test_start_date - timedelta(days=1)),
            "test_start": str(test_start_date),
            "test_end": str(latest_labeled_date),
            "test_days": args.test_days,
            "validation_days": args.validation_days,
        }

        mlflow.set_tracking_uri(os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000"))
        mlflow.set_experiment("SmartStock-M5-Forecasting")
        run_metrics: dict[str, dict[str, float]] = {}

        baseline = test.withColumn("prediction", F.col("seasonal_naive_next_day").cast("double"))
        validation_baseline = validation.withColumn(
            "prediction", F.col("seasonal_naive_next_day").cast("double")
        )
        validation_metrics = {"lag_7_baseline": metrics(validation_baseline)}
        with mlflow.start_run(run_name="lag-7-baseline"):
            baseline_metrics = metrics(baseline)
            mlflow.log_params({"model": "lag_7_baseline", **split_params})
            mlflow.log_metrics(baseline_metrics)
            mlflow.log_metrics({f"validation_{key}": value for key, value in
                                validation_metrics["lag_7_baseline"].items()})
            run_metrics["lag_7_baseline"] = baseline_metrics

        assembler = VectorAssembler(inputCols=FEATURES, outputCol="features", handleInvalid="keep")
        candidates = [
            ("linear_regression", LinearRegression(featuresCol="features", labelCol=LABEL, maxIter=50, regParam=0.1)),
            ("random_forest", RandomForestRegressor(featuresCol="features", labelCol=LABEL, numTrees=40, maxDepth=8, seed=42)),
        ]
        pipelines = {}
        evaluation_frames = [baseline.withColumn("model_name", F.lit("lag_7_baseline"))]
        for name, estimator in candidates:
            pipeline = Pipeline(stages=[assembler, estimator])
            model = pipeline.fit(train)
            validation_metrics[name] = metrics(model.transform(validation).withColumn(
                "prediction", F.greatest(F.lit(0.0), F.col("prediction")),
            ))
            predicted = model.transform(test).withColumn(
                "prediction", F.greatest(F.lit(0.0), F.col("prediction")),
            )
            evaluation_frames.append(predicted.withColumn("model_name", F.lit(name)))
            model_metrics = metrics(predicted)
            with mlflow.start_run(run_name=name):
                mlflow.log_params({"model": name, "features": ",".join(FEATURES), **split_params})
                if name == "random_forest":
                    mlflow.log_params({"num_trees": 40, "max_depth": 8, "seed": 42})
                else:
                    mlflow.log_params({"max_iter": 50, "reg_param": 0.1})
                mlflow.log_metrics(model_metrics)
                mlflow.log_metrics({f"validation_{key}": value for key, value in
                                    validation_metrics[name].items()})
                run_metrics[name] = model_metrics
            pipelines[name] = pipeline

        best_name = min(pipelines, key=lambda name: validation_metrics[name]["mae"])
        evaluation_columns = [
            "target_date", "store_id", "item_id", "cat_id", LABEL, "prediction", "model_name",
        ]
        scored_test = evaluation_frames[0].select(*evaluation_columns)
        for frame in evaluation_frames[1:]:
            scored_test = scored_test.unionByName(frame.select(*evaluation_columns))
        overwrite_delta(scored_test, root / "gold" / "forecast_evaluation")

        with mlflow.start_run(run_name=f"selected-{best_name}") as selected_run:
            mlflow.log_params({"selected_model": best_name, "selection_metric": "validation_mae",
                               "refit_through": str(latest_labeled_date), **split_params})
            mlflow.log_metrics({f"held_out_{key}": value for key, value in run_metrics[best_name].items()})
            best_model = pipelines[best_name].fit(eligible)
            with tempfile.TemporaryDirectory(prefix="smartstock-model-") as temporary:
                model_dir = Path(temporary) / "spark-model"
                best_model.write().save(str(model_dir))
                mlflow.log_artifacts(str(model_dir), artifact_path="spark_model")
            model_run_id = selected_run.info.run_id

        latest_window = Window.partitionBy("store_id", "item_id").orderBy(F.col("event_date").desc())
        latest = (
            data.na.fill({"sell_price": 0.0, "price_change_7": 0.0})
            .withColumn("_row_number", F.row_number().over(latest_window))
            .filter(F.col("_row_number") == 1)
            .drop("_row_number")
        )
        scored = best_model.transform(latest)
        forecasts = (
            scored.withColumn("forecast_date", F.date_add("event_date", 1))
            .withColumn("forecast_qty", F.greatest(F.lit(0.0), F.col("prediction")))
            .withColumn("model_name", F.lit(best_name))
            .withColumn("model_run_at_utc", F.lit(datetime.now(timezone.utc).isoformat()))
            .withColumn("model_run_id", F.lit(model_run_id))
            .withColumn("mean_observed_demand", F.col("rolling_mean_28"))
            .select("forecast_date", "store_id", "item_id", "dept_id", "cat_id", "state_id",
                    "forecast_qty", "model_name", "model_run_at_utc", "model_run_id", "mean_observed_demand")
        )
        forecast_path = root / "gold" / "forecast_next_day"
        overwrite_delta(forecasts, forecast_path)

        risk = (
            forecasts.withColumn(
                "scenario_days",
                (F.pmod(F.xxhash64("store_id", "item_id"), F.lit(10)) + F.lit(1)).cast("int"),
            )
            .withColumn("simulated_on_hand", F.round(F.col("mean_observed_demand") * F.col("scenario_days")).cast("long"))
            .withColumn("simulated_replenishment", F.lit(0))
            .withColumn("alert_threshold_days", F.lit(3))
            .withColumn("coverage_days", F.when(F.col("forecast_qty") > 0, F.col("simulated_on_hand") / F.col("forecast_qty")).otherwise(F.lit(None)))
            .withColumn(
                "risk_level",
                F.when(F.col("coverage_days").isNull(), "no_demand")
                .when(F.col("coverage_days") < F.col("alert_threshold_days"), "high")
                .when(F.col("coverage_days") < 7, "medium")
                .otherwise("low"),
            )
            .withColumn("inventory_source", F.lit("simulated from observed 28-day average and seeded 1–10 days of stock"))
        )
        risk_path = root / "gold" / "stock_risk"
        overwrite_delta(risk, risk_path)

        latest_data_date = data.agg(F.max("event_date").alias("max_date")).first()["max_date"]
        daily_history = (
            spark.read.format("delta").load(str(root / "gold" / "daily_sales"))
            .filter(F.col("event_date") >= F.lit(latest_data_date - timedelta(days=89)))
            .groupBy("event_date")
            .agg(F.sum("sales_qty").alias("units"))
            .orderBy("event_date")
            .collect()
        )
        risk_counts = {
            row["risk_level"]: row["count"]
            for row in risk.groupBy("risk_level").count().collect()
        }
        forecast_rows = [
            {
                "forecast_date": str(row["forecast_date"]),
                "store_id": row["store_id"],
                "item_id": row["item_id"],
                "forecast_qty": float(row["forecast_qty"]),
                "simulated_on_hand": int(row["simulated_on_hand"]),
                "coverage_days": None if row["coverage_days"] is None else float(row["coverage_days"]),
                "risk_level": row["risk_level"],
            }
            for row in risk.orderBy(F.desc("forecast_qty")).limit(100).collect()
        ]

        report = {
            "run_at_utc": datetime.now(timezone.utc).isoformat(),
            "feature_table": feature_path,
            **split_params,
            "train_rows": split_counts["train"],
            "validation_rows": split_counts["validation"],
            "test_rows": split_counts["test"],
            "metrics": run_metrics,
            "validation_metrics": validation_metrics,
            "selected_model": best_name,
            "model_run_id": model_run_id,
            "beats_lag7_on_test": run_metrics[best_name]["mae"] < baseline_metrics["mae"],
            "forecast_path": str(forecast_path),
            "stock_risk_path": str(risk_path),
            "inventory_is_simulated": True,
        }
        report_dir = root / "reports"
        report_dir.mkdir(parents=True, exist_ok=True)
        (report_dir / "forecast_metrics_latest.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
        dashboard_report = {
            "generated_at_utc": report["run_at_utc"],
            "selected_model": best_name,
            "inventory_is_simulated": True,
            "risk_counts": risk_counts,
            "daily_sales_90d": [
                {"date": str(row["event_date"]), "units": int(row["units"])}
                for row in daily_history
            ],
            "forecast_rows": forecast_rows,
        }
        (report_dir / "dashboard_latest.json").write_text(
            json.dumps(dashboard_report, indent=2), encoding="utf-8"
        )
        print(f"Forecast selected: {best_name}; metrics: {run_metrics}")
        print(f"Forecast output: {forecast_path}; simulated stock risk: {risk_path}; dashboard report: {report_dir / 'dashboard_latest.json'}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

"""Record the selected full M5 benchmark model, forecasts and score reports in MLflow."""

import argparse
import json
from pathlib import Path

import mlflow


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("result_directory", type=Path)
    parser.add_argument("--airflow-run-id", required=True)
    args = parser.parse_args()
    result = json.loads((args.result_directory / "benchmark_m5.json").read_text())
    winner = result["selected_model"]
    mlflow.set_experiment("SmartStock M5 28-day hierarchy")
    with mlflow.start_run(run_name=winner) as run:
        mlflow.log_params({
            "airflow_run_id": args.airflow_run_id, "code_revision": result["code_revision"],
            "benchmark_code_sha256": result["benchmark_code_sha256"], "selected_model": winner,
            "selection_metric": "mean_wrmsse", "train_cutoff": result["final_training_cutoff"],
            "forecast_first_day": result["forecast_start"], "forecast_last_day": result["forecast_end"],
            "series": result["series"],
        })
        mlflow.log_metrics({f"mean_wrmsse_{name}": score for name, score in result["mean_wrmsse"].items()})
        for path in sorted(args.result_directory.iterdir()):
            if path.name in {"benchmark_m5.json", "rmsse_by_series.csv.gz", "forecast_d1942_d1969.csv.gz",
                             "aggregate_accuracy.csv", "price_coverage.csv", "m5_submission.csv.gz"} or (
                path.name.startswith("selected_model.")
            ):
                mlflow.log_artifact(str(path))
        run_id = run.info.run_id
    reference = {"mlflow_run_id": run_id, "airflow_run_id": args.airflow_run_id, "model": winner}
    (args.result_directory / "mlflow_registration.json").write_text(json.dumps(reference, indent=2) + "\n")
    print(json.dumps(reference))


if __name__ == "__main__":
    main()

"""Check the archived successful Airflow run and failed quality-gate evidence."""

import argparse
import json
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("evidence", type=Path)
    args = parser.parse_args()
    base = args.evidence
    manifest = json.loads((base / "manifest.json").read_text())
    gate = json.loads((base / "gate-evidence.json").read_text())
    states = json.loads((base / "final-tasks.json").read_text())
    stages = {record["task_id"]: record for record in manifest["stages"]}
    checkpoints = (base / "gate-checksums.txt").read_text().splitlines()
    assert manifest["status"] == "success" and len(states) == 12 and len(stages) == 11
    assert all(row["state"] == "success" for row in states)
    assert all(row["run_id"] == manifest["run_id"] and row["exit_code"] == 0
               and row["duration_seconds"] >= 0 for row in stages.values())

    audit = manifest["warehouse"]
    assert audit["airflow_run_id"] == manifest["run_id"]
    assert audit["silver_rows"] == audit["unique_events"] == 191300
    assert audit["forecast_rows"] == 100
    assert audit["invalid_rows"] == 1 and audit["mlflow_model_artifact"]
    assert len(audit["source_sha256"]) == 3
    assert stages["m5_to_bronze"]["outputs_after"]["bronze/batch_sales"]["rows"] == audit["silver_rows"]
    assert stages["quality_and_silver"]["outputs_after"]["silver/sales"]["rows"] == audit["silver_rows"]
    assert stages["publish_replenishment"]["outputs_after"]["gold/replenishment_scenarios"]["rows"] == 100
    assert manifest["superset"]["run_id"] == manifest["run_id"]
    assert manifest["superset"]["table_rows_after"] == {"daily_sales": 191300, "forecast_evaluation": 8400,
                                                        "stock_risk": 100}
    assert len(manifest["superset"]["reader_view_rows"]) == 4
    assert all(manifest["superset"]["reader_view_rows"].values())

    assert gate["quality"]["invalid_rows"] == 1
    assert gate["quality"]["valid_rows_withheld"] == 191300
    assert gate["tasks"]["quality_and_silver"] == "failed"
    blocked = sum(state == "upstream_failed" for state in gate["tasks"].values())
    assert blocked == 8
    assert len(gate["failed_attempts"]) == 2
    assert all(row["outputs_before"]["silver/sales"] == row["outputs_after"]["silver/sales"]
               for row in gate["failed_attempts"])
    assert len(checkpoints) == 4 and all(line.endswith(": OK") for line in checkpoints)
    print(json.dumps({"successful_tasks": len(states), "stage_receipts": len(stages), "blocked_tasks": blocked,
                      "unchanged_publication_checksums": len(checkpoints), "silver_rows": audit["silver_rows"],
                      "forecast_rows": audit["forecast_rows"], "superset_views": 4, "run_id": manifest["run_id"]},
                     indent=2))


if __name__ == "__main__":
    main()

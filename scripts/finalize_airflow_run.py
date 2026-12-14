"""Publish the versioned run manifest and its business summary."""

import json
import os
from pathlib import Path

from trace_airflow_stage import ROOT, run_directory, write_json


run_id = os.environ["SMARTSTOCK_RUN_ID"]
tasks = os.environ["SMARTSTOCK_EXPECTED_TASKS"].split(",")
directory = run_directory(run_id)
stages = []
for task in tasks:
    receipts = [json.loads(path.read_text()) for path in directory.glob(f"{task}.*.json")]
    last = max(receipts, key=lambda row: row["attempt"], default=None)
    if not last or last["exit_code"] != 0 or last["run_id"] != run_id:
        raise ValueError(f"Missing successful stage receipt for {task}")
    stages.append(last)
audit = json.loads((ROOT / "reports" / "pipeline_audit_latest.json").read_text())
if audit["airflow_run_id"] != run_id:
    raise ValueError("The warehouse audit belongs to a different Airflow run")
bi_file = directory / "superset_publication.json"
bi = json.loads(bi_file.read_text()) if "publish_superset" in tasks else None
if bi and bi["run_id"] != run_id:
    raise ValueError("The Superset publication belongs to a different Airflow run")
manifest = {"run_id": run_id, "status": "success", "stages": stages, "warehouse": audit, "superset": bi}
summary = (
    "# SmartStock AI business report\n\n"
    f"Airflow run `{run_id}`\n\n"
    f"- Consolidated sales records — {audit['silver_rows']:,}\n"
    f"- Units sold — {audit['units']:,}\n"
    f"- Invalid records quarantined — {audit['invalid_rows']:,}\n"
    f"- Next-day forecasts — {audit['forecast_rows']:,} for {audit['forecast_date']}\n"
    f"- Simulated stock risks — {json.dumps(audit['risk_counts'], sort_keys=True)}\n"
    f"- Selected model — {audit['selected_model']} in MLflow run `{audit['model_run_id']}`\n"
    f"- Superset — {'refreshed and verified' if bi else 'disabled for this deployment'}\n"
)
report = directory / "business_report.md"
temporary = report.with_suffix(".tmp")
temporary.write_text(summary, encoding="utf-8")
temporary.replace(report)
write_json(directory / "manifest.json", manifest)
write_json(ROOT / "reports" / "airflow_run_latest.json", manifest)
print(f"Published verified report for {run_id} with {len(stages)} stage receipts")

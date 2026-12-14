"""Run one Airflow stage and record input/output row counts from Delta metadata."""

import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
from datetime import datetime, timezone
from urllib.parse import unquote

import pyarrow.parquet as pq


ROOT = Path("/opt/smartstock/data/lakehouse")
STAGES = {
    "check_m5_sources": ((), ()),
    "m5_to_bronze": ((), ("bronze/batch_sales",)),
    "audit_bronze": (("bronze/batch_sales",), ()),
    "quality_and_silver": (("bronze/batch_sales", "bronze/stream_sales"), ("silver/sales", "quarantine/sales")),
    "audit_reconciliation": (("bronze/batch_sales", "bronze/stream_sales", "silver/sales"), ()),
    "build_gold": (("silver/sales",), ("gold/daily_sales", "gold/sales_cube", "gold/dim_product",
                                    "gold/dim_store", "gold/dim_category", "gold/dim_calendar")),
    "build_features": (("gold/daily_sales",), ("gold/forecast_features",)),
    "train_forecast": (("gold/forecast_features",), ("gold/forecast_evaluation", "gold/forecast_next_day",
                                                      "gold/stock_risk")),
    "publish_replenishment": (("gold/daily_sales", "gold/stock_risk"), ("gold/replenishment_scenarios",)),
    "audit_publication": (("silver/sales", "gold/sales_cube", "gold/forecast_next_day", "gold/stock_risk"), ()),
    "publish_superset": (("gold/daily_sales", "gold/forecast_evaluation", "gold/stock_risk",
                          "gold/replenishment_scenarios"), ()),
}


def run_directory(run_id):
    return ROOT / "reports" / "runs" / hashlib.sha256(run_id.encode()).hexdigest()


def write_json(path, data):
    path.parent.mkdir(exist_ok=True, parents=True)
    temp = path.with_suffix(".tmp")
    temp.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
    temp.replace(path)


def delta_count(path):
    log = path / "_delta_log"
    if not log.is_dir():
        return None
    active = {}
    current = -1
    checkpoint = log / "_last_checkpoint"
    if checkpoint.is_file():
        meta = json.loads(checkpoint.read_text())
        current = meta["version"]
        prefix = f"{current:020d}.checkpoint"
        if "v2Checkpoint" in meta:
            raise ValueError(f"Tracing requires a classic Delta checkpoint: {path}")
        parts = sorted(log.glob(prefix + "*.parquet"))
        if len(parts) != meta.get("parts", 1):
            raise ValueError(f"Missing Delta checkpoint parts: {path}")
        for part in parts:
            for add in pq.read_table(part, columns=["add"]).column("add").to_pylist():
                if add:
                    active[add["path"]] = add
    for record in sorted(log.glob("[0-9]" * 20 + ".json")):
        version = int(record.stem)
        if version <= current:
            continue
        if version != current + 1:
            raise ValueError(f"Missing Delta revision {current + 1}: {path}")
        for line in record.read_text().splitlines():
            action = json.loads(line)
            if "remove" in action:
                active.pop(action["remove"]["path"], None)
            if "add" in action:
                add = action["add"]
                active[add["path"]] = add
        current = version
    rows = 0
    for name, add in active.items():
        stats = json.loads(add["stats"]) if add.get("stats") else add.get("stats_parsed")
        count = None if stats is None else stats.get("numRecords")
        if count is None:
            count = pq.ParquetFile(path / unquote(name)).metadata.num_rows
        rows += count - (add.get("deletionVector") or {}).get("cardinality", 0)
    return {"rows": rows, "delta_version": current}


def main():
    task, *command = sys.argv[1:]
    run_id = os.environ["SMARTSTOCK_RUN_ID"]
    attempt = int(os.environ["SMARTSTOCK_ATTEMPT"])
    inputs, outputs = STAGES[task]
    started = datetime.now(timezone.utc)
    evidence = {"run_id": run_id, "task_id": task, "attempt": attempt, "started_at": started.isoformat()}
    status = 1
    try:
        evidence["inputs"] = {table: delta_count(ROOT / table) for table in inputs}
        evidence["outputs_before"] = {table: delta_count(ROOT / table) for table in outputs}
        if task == "check_m5_sources":
            raw = ROOT.parent / "raw" / "m5"
            evidence["source_files"] = {name: (raw / name).stat().st_size for name in
                                        ("calendar.csv", "sell_prices.csv", "sales_train_validation.csv")}
        print(json.dumps({"stage_started": evidence}), flush=True)
        status = subprocess.run(command, check=False).returncode
        evidence["outputs_after"] = {table: delta_count(ROOT / table) for table in outputs}
    except Exception:
        status = 1
        raise
    finally:
        finished = datetime.now(timezone.utc)
        evidence.update({"exit_code": status, "finished_at": finished.isoformat(),
                         "duration_seconds": round((finished - started).total_seconds(), 3)})
        write_json(run_directory(run_id) / f"{task}.{attempt}.json", evidence)
        print(json.dumps({"stage_finished": evidence}), flush=True)
    raise SystemExit(status)


if __name__ == "__main__":
    main()

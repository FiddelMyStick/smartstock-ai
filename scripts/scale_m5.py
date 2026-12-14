"""Run bounded Spark experiments in independent Docker containers and record resources."""

import argparse
import hashlib
import json
import re
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path


IMAGE = "smartstock-spark:4.0.1-delta4.0.0"
STAGES = {
    "bronze": ("src/smartstock/ingestion/m5_to_bronze.py", "--output-dir"),
    "silver": ("src/smartstock/quality/bronze_to_silver.py", "--lakehouse-dir"),
    "gold": ("src/smartstock/gold/build_gold.py", "--lakehouse-dir"),
}


def memory_bytes(text):
    units = {"B": 1, "KiB": 1024, "MiB": 1024**2, "GiB": 1024**3}
    match = re.fullmatch(r"(\d+(?:\.\d+)?)\s*(B|KiB|MiB|GiB)", text.split("/")[0].strip())
    return round(float(match[1]) * units[match[2]]) if match else 0


def printed_size(root):
    return sum(path.stat().st_size for path in root.rglob("*") if path.is_file())


def execute(stage, container, code, raw, output, series, evidence):
    script, arg = STAGES[stage]
    command = [
        "docker", "run", "--name", container, "--cpus", "4", "--memory", "4608m",
        "--mount", f"type=bind,src={code},dst=/work,readonly",
        "--mount", f"type=bind,src={raw},dst=/raw,readonly",
        "--mount", f"type=bind,src={output},dst=/results",
        "--entrypoint", "/opt/spark/bin/spark-submit", IMAGE,
        "--master", "local[3]", "--driver-memory", "3g",
        "--conf", "spark.jars.ivy=/tmp/spark-home/.ivy2.5.2/cache",
        "--conf", "spark.sql.shuffle.partitions=16",
        "--repositories", "https://repo.maven.apache.org/maven2",
        "--packages", "io.delta:delta-spark_2.13:4.0.0",
        f"/work/{script}", arg, "/results",
    ]
    if stage == "bronze":
        command.extend(("--input-dir", "/raw", "--limit-series", str(series)))
    started = time.monotonic()
    peak = 0
    with (evidence / f"{stage}.log").open("w") as log:
        worker = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT)
        while worker.poll() is None:
            stats = subprocess.run(
                ["docker", "stats", "--no-stream", "--format", "{{.MemUsage}}", container],
                capture_output=True, text=True, timeout=12, check=False,
            )
            peak = max(peak, memory_bytes(stats.stdout.strip()))
            time.sleep(0.5)
    status = {"elapsed_seconds": round(time.monotonic() - started, 2), "sampled_peak_bytes": peak,
              "disk_bytes_after_stage": printed_size(output), "exit_code": worker.returncode}
    if worker.returncode:
        raise RuntimeError(f"{stage} failed in {container}; see {evidence / (stage + '.log')}")
    return status


def delta_inserted_rows(path):
    commit = next((path / "_delta_log").glob("00000000000000000000.json"))
    return sum(
        json.loads(add["stats"])["numRecords"]
        for line in commit.read_text().splitlines()
        if (add := json.loads(line).get("add")) and add.get("stats")
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--series", type=int, nargs="+", default=[100, 1000])
    args = parser.parse_args()
    if min(args.series) < 1 or len(set(args.series)) != len(args.series):
        raise ValueError("Choose distinct positive series counts")
    code = Path(__file__).resolve().parents[1]
    root = args.out.resolve()
    root.mkdir(parents=True, exist_ok=False)
    identifier = datetime.now(timezone.utc).strftime("%y%m%d%H%M%S")
    report = {"run_id": identifier, "scope": "First N series in the original CSV order",
              "memory_method": "Maximum docker stats sample, polled during each container run",
              "source_sha256": {file.name: hashlib.file_digest(file.open("rb"), "sha256").hexdigest()
                                for file in sorted(args.raw.glob("*.csv"))},
              "runs": []}
    for series in args.series:
        run = root / str(series)
        warehouse = run / "lakehouse"
        warehouse.mkdir(parents=True)
        warehouse.chmod(0o1777)
        evidence = run / "logs"
        evidence.mkdir()
        stages = {
            stage: execute(stage, f"smartstock-scale-{identifier}-{series}-{stage}", code,
                           args.raw.resolve(), warehouse, series, evidence)
            for stage in STAGES
        }
        quality = json.loads((warehouse / "reports" / "bronze_quality_latest.json").read_text())
        bronze = delta_inserted_rows(warehouse / "bronze" / "batch_sales")
        gold = delta_inserted_rows(warehouse / "gold" / "daily_sales")
        if not bronze == quality["silver_rows"] == gold or bronze != series * 1913:
            raise ValueError(f"Inconsistent row counts at scope {series}")
        features = int(re.search(r"complete 28-day history: (\d+)",
                                 (evidence / "gold.log").read_text())[1])
        report["runs"].append({"requested_series": series, "bronze_rows": bronze,
                               "silver_rows": quality["silver_rows"], "gold_rows": gold,
                               "complete_feature_rows": features, "quarantine_rows": quality["invalid_rows"],
                               "stages": stages})
        (root / "scale_report.json").write_text(json.dumps(report, indent=2) + "\n")
        print(json.dumps(report["runs"][-1]), flush=True)


if __name__ == "__main__":
    main()

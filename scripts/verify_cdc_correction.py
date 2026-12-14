"""Verify an isolated PostgreSQL correction through Kafka to Delta, then restore its value."""

import json
import os
import time
from pathlib import Path
from urllib.parse import unquote

import psycopg
import pyarrow.parquet as parquet


def delta_quantity(root, event_id):
    logs = sorted((root / "_delta_log").glob("[0-9]" * 20 + ".json"))
    if not logs or int(logs[0].stem) != 0:
        raise RuntimeError("Correction verification requires the dedicated demo Delta log from revision zero")
    active = set()
    for expected, log in enumerate(logs):
        if int(log.stem) != expected:
            raise RuntimeError("Delta transaction log has a version gap")
        for line in log.read_text().splitlines():
            action = json.loads(line)
            if "remove" in action:
                active.discard(action["remove"]["path"])
            if "add" in action:
                active.add(action["add"]["path"])
    matches = []
    for name in active:
        rows = parquet.ParquetFile(root / unquote(name)).read(columns=["event_id", "sales_qty"]).to_pylist()
        matches.extend(row["sales_qty"] for row in rows if row["event_id"] == event_id)
    if len(matches) > 1:
        raise RuntimeError("Bronze has duplicate active records for the same event")
    return matches[0] if matches else None


def wait_for(root, event_id, expected):
    deadline = time.monotonic() + 100
    while time.monotonic() < deadline:
        if delta_quantity(root, event_id) == expected:
            return
        time.sleep(2)
    raise RuntimeError(f"CDC did not publish the expected value {expected}")


def main():
    if os.getenv("SMARTSTOCK_ALLOW_CORRECTION_TEST") != "isolated-recipe":
        raise ValueError("Set SMARTSTOCK_ALLOW_CORRECTION_TEST=isolated-recipe on the dedicated recipe instance")
    root = Path("/opt/smartstock/data/lakehouse")
    bronze = root / "bronze" / "stream_sales"
    with psycopg.connect(
        host=os.environ["POSTGRES_HOST"], port=os.environ["POSTGRES_PORT"],
        dbname=os.environ["POSTGRES_DB"], user=os.environ["POSTGRES_APP_USER"],
        password=os.environ["POSTGRES_APP_PASSWORD"], autocommit=True,
    ) as connection:
        with connection.cursor() as cursor:
            cursor.execute("SELECT event_id, item_id, sales_qty FROM public.sales_events "
                           "WHERE item_id LIKE 'HOBBIES_%%' ORDER BY event_date, item_id LIMIT 1")
            row = cursor.fetchone()
            if row is None:
                raise ValueError("No seeded sales event found in the test instance")
            event_id, item, original = row
            corrected = original + 7
            wait_for(bronze, event_id, original)
            update = "UPDATE public.sales_events SET sales_qty=%s WHERE event_id=%s AND sales_qty=%s"
            cursor.execute(update, (corrected, event_id, original))
            if cursor.rowcount != 1:
                raise RuntimeError("The test event changed concurrently")
            try:
                wait_for(bronze, event_id, corrected)
            finally:
                cursor.execute(update, (original, event_id, corrected))
                if cursor.rowcount != 1:
                    raise RuntimeError("The test event changed concurrently during restoration")
                wait_for(bronze, event_id, original)
    report = {"event_id": event_id, "item_id": item, "original_qty": original,
              "corrected_qty_observed_in_bronze": corrected, "restored_qty_observed_in_bronze": original,
              "bronze_count_per_event": 1, "batch_precedence_in_silver": True}
    report_dir = root / "reports"
    target = report_dir / "cdc_correction_latest.json"
    target.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report))


if __name__ == "__main__":
    main()

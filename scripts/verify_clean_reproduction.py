"""Reconcile the clean demo against source CSVs and the published Delta tables."""
import csv
import hashlib
import json
import math
from collections import defaultdict
from itertools import islice
from pathlib import Path
from urllib.parse import unquote

import pyarrow.parquet as pq

ROOT = Path("/opt/smartstock/data")
LAKE = ROOT / "lakehouse"


def delta_rows(table, columns=None):
    path = LAKE / table
    active = {}
    log = path / "_delta_log"
    version = -1
    checkpoint = log / "_last_checkpoint"
    if checkpoint.exists():
        meta = json.loads(checkpoint.read_text())
        version = meta["version"]
        for part in sorted(log.glob(f"{version:020d}.checkpoint*.parquet")):
            for add in pq.read_table(part, columns=["add"]).column("add").to_pylist():
                if add:
                    active[add["path"]] = add
    for record in sorted(log.glob("[0-9]" * 20 + ".json")):
        if int(record.stem) <= version:
            continue
        for line in record.read_text().splitlines():
            action = json.loads(line)
            if "remove" in action:
                active.pop(action["remove"]["path"], None)
            if "add" in action:
                add = action["add"]
                active[add["path"]] = add
    for name, add in active.items():
        if add.get("deletionVector"):
            raise ValueError("Unexpected deletion vector; use a Delta-aware reader")
        yield from pq.ParquetFile(path / unquote(name)).read(columns=columns).to_pylist()


def key(row):
    return row["event_date"].isoformat(), row["store_id"], row["item_id"]


def source_rows():
    base = ROOT / "raw/m5"
    with (base / "sales_train_validation.csv").open() as f:
        scope = list(islice(csv.DictReader(f), 100))
    keys = {(r["store_id"], r["item_id"]) for r in scope}
    with (base / "calendar.csv").open() as f:
        calendar = {r["d"]: (r["date"], r["wm_yr_wk"]) for r in csv.DictReader(f)}
    with (base / "sell_prices.csv").open() as f:
        prices = {(r["store_id"], r["item_id"], r["wm_yr_wk"]): float(r["sell_price"])
                  for r in csv.DictReader(f) if (r["store_id"], r["item_id"]) in keys}
    result = {}
    for row in scope:
        for day, value in row.items():
            if day.startswith("d_"):
                date, week = calendar[day]
                result[(date, row["store_id"], row["item_id"])] = (
                    int(value), prices.get((row["store_id"], row["item_id"], week)), row["cat_id"])
    return result


def analytical_checks():
    expected = source_rows()
    assert len(expected) == 191300
    cube = defaultdict(lambda: [0, 0.0, 0, 0])
    for (date, store, item), (quantity, price, category) in expected.items():
        for level in range(8):
            group = (None if level & 4 else date, None if level & 2 else store,
                     None if level & 1 else category, level)
            totals = cube[group]
            totals[0] += quantity
            if price is None:
                totals[2] += quantity
            else:
                totals[1] += quantity * price
                totals[3] += 1

    for table in ("bronze/batch_sales", "silver/sales", "gold/daily_sales"):
        seen = set()
        columns = ["event_date", "store_id", "item_id", "sales_qty", "sell_price", "cat_id"]
        for row in delta_rows(table, columns):
            k = key(row)
            assert k not in seen
            seen.add(k)
            quantity, price, category = expected[k]
            assert row["sales_qty"] == quantity and row["cat_id"] == category
            assert row["sell_price"] is None if price is None else math.isclose(row["sell_price"], price, abs_tol=1e-9)
        assert seen == set(expected), table
    seen = set()
    for row in delta_rows("gold/sales_cube"):
        group = (str(row["event_date"]) if row["event_date"] else None, row["store_id"], row["cat_id"], row["aggregation_level"])
        assert group not in seen
        seen.add(group)
        qty, revenue, missing_units, priced_rows = cube[group]
        assert row["units"] == qty and row["units_missing_price"] == missing_units
        assert row["revenue_known_price"] is None if not priced_rows else math.isclose(row["revenue_known_price"], revenue, abs_tol=1e-6)
    assert seen == set(cube)
    for name, field, values in [
        ("dim_product", "item_id", {k[2] for k in expected}),
        ("dim_store", "store_id", {k[1] for k in expected}),
        ("dim_calendar", "event_date", {k[0] for k in expected})]:
        keys = [str(row[field]) for row in delta_rows("gold/" + name, [field])]
        assert len(keys) == len(set(keys)) and set(keys) == values
    stream = list(delta_rows("bronze/stream_sales"))
    quarantine = list(delta_rows("quarantine/sales"))
    assert len(stream) == len({r["event_id"] for r in stream}) == 21
    assert len(quarantine) == 1 and quarantine[0]["sales_qty"] < 0
    overlap = [r for r in stream if key(r) in expected]
    assert len(overlap) == 20
    for row in overlap:
        date, store, item = key(row)
        assert row["event_id"] == hashlib.sha256(f"{date}|{store}|{item}".encode()).hexdigest()
        assert row["sales_qty"] == expected[key(row)][0]
    totals = cube[(None, None, None, 7)]
    return {"source_rows": len(expected), "silver_unique": len(expected), "cube_rows":len(cube),
            "units": totals[0], "revenue_known_price": round(totals[1], 2),
            "missing_price_units": totals[2], "missing_price_rows": len(expected)-totals[3],
            "product_keys": len({k[2] for k in expected}), "store_keys": len({k[1] for k in expected}),
            "date_keys": len({k[0] for k in expected}), "replay_overlap": len(overlap),
            "example_event_id": overlap[0]["event_id"], "quarantined_rows": len(quarantine)}


def forecast_checks():
    report = json.loads((LAKE / "reports/forecast_metrics_latest.json").read_text())
    actual = defaultdict(list)
    keys = defaultdict(set)
    for row in delta_rows("gold/forecast_evaluation"):
        model = row["model_name"]
        k = (row["target_date"].isoformat(), row["store_id"], row["item_id"])
        assert k not in keys[model]
        keys[model].add(k)
        actual[model].append(row["prediction"]-row["target_next_day"])
    assert set(actual) == {"lag_7_baseline", "linear_regression", "random_forest"}
    assert all(len(k) == 2800 and k == keys["lag_7_baseline"] for k in keys.values())
    assert len({k[0] for k in keys["lag_7_baseline"]}) == 28
    for model, errors in actual.items():
        metrics = report["metrics"][model]
        assert math.isclose(metrics["mae"],sum(map(abs,errors))/len(errors),abs_tol=1e-9)
        assert math.isclose(metrics["rmse"],math.sqrt(sum(e*e for e in errors)/len(errors)),abs_tol=1e-9)
    forecasts = list(delta_rows("gold/forecast_next_day"))
    assert len(forecasts) == len({(r["store_id"],r["item_id"]) for r in forecasts}) == 100
    assert {str(r["forecast_date"]) for r in forecasts} == {"2016-04-25"}
    risk = next(r for r in delta_rows("gold/stock_risk") if r["item_id"]=="HOBBIES_1_019" and r["store_id"]=="CA_1")
    assert math.isclose(risk["simulated_on_hand"]/risk["forecast_qty"], risk["coverage_days"], abs_tol=1e-9)
    assert risk["coverage_days"] < risk["alert_threshold_days"] and risk["risk_level"]=="high"
    return {"train_start": report["train_start"], "train_end":report["train_end"],
            "validation_start":report["validation_start"], "validation_end":report["validation_end"],
            "test_start":report["test_start"], "test_end":report["test_end"], "metrics":report["metrics"],
            "validation_metrics":report["validation_metrics"], "selected_model":report["selected_model"],
            "model_run_id":report["model_run_id"], "forecast_rows":len(forecasts), "forecast_date":"2016-04-25",
            "risk_example":{k:risk[k] for k in ("item_id","store_id","forecast_qty","simulated_on_hand",
            "coverage_days","alert_threshold_days","risk_level","scenario_days","mean_observed_demand")}}


if __name__ == "__main__":
    print(json.dumps({"analytical":analytical_checks(),"forecast":forecast_checks()}, indent=2))

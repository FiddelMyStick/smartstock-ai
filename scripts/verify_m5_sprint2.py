"""Verify the Sprint 2 benchmark exports against the original M5 inputs."""

import argparse
from collections import defaultdict
import csv
import gzip
import io
import json
import math
from pathlib import Path
from zipfile import ZipFile


DAYS = [f"F{day}" for day in range(1, 29)]


def check_submission(archive, output, model):
    with ZipFile(archive) as original, io.TextIOWrapper(original.open("sample_submission.csv")) as sample:
        template = csv.DictReader(sample)
        with gzip.open(output / "m5_submission.csv.gz", "rt") as data:
            forecasts = csv.DictReader(data)
            assert forecasts.fieldnames == template.fieldnames == ["id", *DAYS]
            public, private = {}, {}
            for expected, row in zip(template, forecasts, strict=True):
                identifier = expected["id"]
                assert row["id"] == identifier
                forecast = tuple(float(row[day]) for day in DAYS)
                assert all(value >= 0 and math.isfinite(value) for value in forecast)
                segment = public if identifier.endswith("_validation") else private
                segment[identifier] = forecast
        assert len(public) == len(private) == 30490
        with gzip.open(output / "forecast_d1942_d1969.csv.gz", "rt") as data:
            private_file = {row["id"]: tuple(float(row[day]) for day in DAYS) for row in csv.DictReader(data)}
        assert private == private_file
        period = int(model.rsplit("_", 1)[1]) if model in {"naive_7", "naive_28"} else None
        if period:
            with io.TextIOWrapper(original.open("sales_train_evaluation.csv")) as data:
                for row in csv.DictReader(data):
                    key = row["id"]
                    expected_public = tuple(int(row[f"d_{1913 - period + 1 + offset % period}"])
                                            for offset in range(28))
                    expected_private = tuple(int(row[f"d_{1941 - period + 1 + offset % period}"])
                                             for offset in range(28))
                    assert public[key.removesuffix("_evaluation") + "_validation"] == expected_public
                    assert private[key] == expected_private
    return len(public) + len(private), period is not None


def check_accuracy(output, report):
    weighted = defaultdict(float)
    weights = defaultdict(float)
    counts = defaultdict(int)
    with gzip.open(output / "rmsse_by_series.csv.gz", "rt") as data:
        for row in csv.DictReader(data):
            key = (row["origin_day"], row["model"], row["level"])
            weight = float(row["weight_within_level"])
            weights[key] += weight
            if row["rmsse"]:
                weighted[key] += weight * float(row["rmsse"])
            else:
                assert weight == 0
            counts[key] += 1
    aggregate_rows = 0
    with (output / "aggregate_accuracy.csv").open() as data:
        for row in csv.DictReader(data):
            key = (row["origin_day"], row["model"], row["level"])
            origin, model, level = key
            scores = report["folds"][origin]["models"][model]["levels"][level]
            total = report["folds"][origin]["models"][model]["levels"]["total"]
            assert counts[key] == int(row["series"]) == scores["series"]
            assert math.isclose(weights[key], 1, abs_tol=1e-9)
            assert math.isclose(weighted[key], float(row["wrmsse"]), abs_tol=1e-9)
            assert int(row["actual_units"]) == total["actual_units"]
            assert math.isclose(float(row["forecast_units"]), total["forecast_units"], abs_tol=1e-7)
            assert row["daily_totals_reconciled"] == "True"
            aggregate_rows += 1
    assert aggregate_rows == len(counts) == len(report["folds"]) * 5 * 12
    return aggregate_rows, sum(counts.values())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    report = json.loads((args.output / "benchmark_m5.json").read_text())
    assert set(report["folds"]) == {"1857", "1885", "1913"}
    assert report["evaluation_labels_available"] is False
    assert report["selected_model"] == min(report["mean_wrmsse"], key=report["mean_wrmsse"].get)
    rows, checked_cutoffs = check_submission(args.archive, args.output, report["selected_model"])
    level_rows, series_rows = check_accuracy(args.output, report)
    missing_rows = 0
    with (args.output / "price_coverage.csv").open() as data:
        for row in csv.DictReader(data):
            assert int(row["origin_day"]) < int(row["forecast_day"]) <= int(row["origin_day"]) + 28
            assert 0 <= int(row["missing_prices"]) <= int(row["series"])
            assert math.isclose(float(row["missing_rate"]), int(row["missing_prices"]) / int(row["series"]))
            missing_rows += 1
    assert missing_rows == 4 * 28 * 10
    print(json.dumps({"submission_rows": rows, "template_order_verified": True,
                      "seasonal_forecasts_checked_against_both_cutoffs": checked_cutoffs,
                      "hierarchy_level_rows_verified": level_rows, "series_rmsse_rows_verified": series_rows,
                      "store_day_price_coverage_rows": missing_rows, "evaluation_labels_available": False},
                     indent=2))


if __name__ == "__main__":
    main()

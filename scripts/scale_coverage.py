"""Measure coverage and business-key uniqueness for fresh scale experiment outputs."""

import argparse
import json
from pathlib import Path

import pandas as pd


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scale_root", type=Path)
    args = parser.parse_args()
    root = args.scale_root
    scale = json.loads((root / "scale_report.json").read_text())
    output = []
    for run in scale["runs"]:
        requested = run["requested_series"]
        source = root / str(requested) / "lakehouse" / "silver" / "sales"
        if [item.name for item in (source / "_delta_log").glob("*.json")] != ["00000000000000000000.json"]:
            raise ValueError("Expected a fresh Delta output with a single initial transaction")
        data = pd.read_parquet(source, columns=["event_date", "item_id", "store_id", "cat_id", "sell_price"])
        first, last = data["event_date"].min(), data["event_date"].max()
        keys = ["event_date", "store_id", "item_id"]
        duplicates = int(data.duplicated(keys).sum())
        series = data[["store_id", "item_id"]].drop_duplicates()
        if duplicates or len(data) != run["silver_rows"] or len(series) != requested:
            raise ValueError(f"Scope {requested} does not reconcile")
        output.append({"requested_series": requested, "observed_series": len(series),
                       "rows": len(data), "duplicate_business_keys": duplicates,
                       "categories": sorted(data["cat_id"].dropna().unique().tolist()),
                       "stores": sorted(data["store_id"].dropna().unique().tolist()),
                       "covered_dates": int(data["event_date"].nunique()),
                       "first_date": str(first), "last_date": str(last),
                       "missing_prices": int(data["sell_price"].isna().sum()),
                       "missing_price_rate": float(data["sell_price"].isna().mean())})
    (root / "coverage_report.json").write_text(json.dumps(output, indent=2) + "\n")
    print(json.dumps(output))


if __name__ == "__main__":
    main()

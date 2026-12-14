"""Offline 28-day M5 benchmark with bottom-up forecasts and official level weights."""

import argparse
import csv
import gzip
import hashlib
import json
import time
from pathlib import Path
from zipfile import ZipFile

import numpy as np
import pandas as pd
import joblib
from scipy.sparse import csr_matrix
from sklearn.ensemble import HistGradientBoostingRegressor, RandomForestRegressor
from sklearn.linear_model import Ridge
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler
from threadpoolctl import threadpool_limits


HORIZON = 28
HISTORY_END = 1941
LEVELS = [
    ("total", ()),
    ("state", ("state_id",)),
    ("store", ("store_id",)),
    ("category", ("cat_id",)),
    ("department", ("dept_id",)),
    ("state_category", ("state_id", "cat_id")),
    ("state_department", ("state_id", "dept_id")),
    ("store_category", ("store_id", "cat_id")),
    ("store_department", ("store_id", "dept_id")),
    ("item", ("item_id",)),
    ("item_state", ("item_id", "state_id")),
    ("item_store", ("item_id", "store_id")),
]
COUNTS = [1, 3, 10, 3, 7, 9, 21, 30, 70, 3049, 9147, 30490]
MODELS = ("naive_7", "naive_28", "linear_regression", "random_forest", "gradient_boosting")
PRICE_FEATURES = ("known_price", "price_missing", "scheduled_price_change_7", "price_change_missing",
                  "historical_price_change_7", "historical_promotion_proxy", "historical_price_missing")


def load_inputs(archive):
    with ZipFile(archive) as bundle:
        files = {name: hashlib.sha256(bundle.read(name)).hexdigest() for name in
                 ("sales_train_validation.csv", "sales_train_evaluation.csv", "calendar.csv", "sell_prices.csv",
                  "sample_submission.csv")}
        days = [f"d_{i}" for i in range(1, HISTORY_END + 1)]
        keys = ["id", "item_id", "dept_id", "cat_id", "store_id", "state_id"]
        with bundle.open("sales_train_evaluation.csv") as file:
            source = pd.read_csv(file, dtype={day: "int16" for day in days})
        index = source[keys].copy()
        values = np.ascontiguousarray(source[days].to_numpy().T)
        del source
        with bundle.open("sales_train_validation.csv") as file:
            validation = pd.read_csv(file, dtype={day: "int16" for day in days[:1913]})
        if not validation["id"].str.replace("_validation$", "", regex=True).tolist() == (
            index["id"].str.replace("_evaluation$", "", regex=True).tolist()
        ) or not np.array_equal(values[:1913].T, validation[days[:1913]].to_numpy()):
            raise ValueError("The provided M5 validation and evaluation histories do not agree")
        del validation
        with bundle.open("calendar.csv") as file:
            calendar = pd.read_csv(file)
        with bundle.open("sample_submission.csv") as file:
            template = pd.read_csv(file, usecols=["id"])
        calendar = calendar.set_index("d").loc[[f"d_{i}" for i in range(1, 1970)]].reset_index()
        series_keys = index[["store_id", "item_id"]].assign(series=np.arange(len(index)))
        weeks = pd.Index(calendar["wm_yr_wk"].unique(), name="wm_yr_wk")
        prices = np.full((len(weeks), len(index)), np.nan, dtype=np.float32)
        with bundle.open("sell_prices.csv") as file:
            for chunk in pd.read_csv(file, chunksize=250_000, dtype={"sell_price": "float32"}):
                mapped = chunk.merge(series_keys, on=["store_id", "item_id"], how="inner")
                positions = weeks.get_indexer(mapped["wm_yr_wk"])
                if (positions < 0).any():
                    raise ValueError("A sell_prices week is absent from the M5 calendar")
                prices[positions, mapped["series"]] = mapped["sell_price"]
    if values.shape != (1941, 30490) or (values < 0).any() or index["id"].duplicated().any():
        raise ValueError("Expected the complete non-negative M5 sample with unique series")
    print(f"Loaded {values.shape[1]} series and {values.shape[0]} labeled days", flush=True)
    if len(template) != 60980 or not template["id"].is_unique:
        raise ValueError("Expected the complete official M5 submission template")
    return index, values, calendar, prices, weeks.get_indexer(calendar["wm_yr_wk"]), files, template["id"]


class Features:
    def __init__(self, index, calendar, prices, week_positions):
        self.prices = prices
        self.week_positions = week_positions
        events = pd.get_dummies(calendar[["event_type_1", "event_type_2"]], dtype=np.float32)
        self.calendar = np.column_stack((np.sin(calendar["wday"] * 2 * np.pi / 7),
                                         np.cos(calendar["wday"] * 2 * np.pi / 7),
                                         calendar["month"] / 12, events)).astype(np.float32)
        self.series = pd.get_dummies(index[["store_id", "dept_id"]], dtype=np.float32).to_numpy()
        states = index["state_id"].map({"CA": 0, "TX": 1, "WI": 2}).to_numpy()
        self.snap = calendar[["snap_CA", "snap_TX", "snap_WI"]].to_numpy()[:, states]

    def at(self, history, day, subset):
        # history contains only observations or predictions strictly before this index.
        historical = history[day - 28:day, subset]
        price = self.prices[self.week_positions[day], subset]
        previous_price = self.prices[self.week_positions[day - 7], subset]
        price_missing = np.isnan(price)
        change_missing = price_missing | np.isnan(previous_price)
        observed_price = self.prices[self.week_positions[day - 1], subset]
        observed_week_ago = self.prices[self.week_positions[day - 8], subset]
        historical_missing = np.isnan(observed_price) | np.isnan(observed_week_ago)
        historical_change = np.nan_to_num(observed_price - observed_week_ago)
        seasonal = np.column_stack((historical[-1], historical[-7], historical[0],
                                    historical[-7:].mean(axis=0), historical.mean(axis=0),
                                    (historical == 0).mean(axis=0)))
        return np.column_stack((
            seasonal, np.nan_to_num(price), price_missing,
            np.nan_to_num(price - previous_price), change_missing,
            historical_change, historical_change < 0, historical_missing,
            self.snap[day, subset], self.series[subset],
            np.broadcast_to(self.calendar[day], (len(subset), self.calendar.shape[1])),
        )).astype(np.float32, copy=False)

    def train(self, history, cutoff, stride, sample_size):
        rng = np.random.default_rng(42)
        days = list(range(28, cutoff, stride))
        if days[-1] != cutoff - 1:
            days.append(cutoff - 1)
        x, y = [], []
        for day in days:
            subset = rng.choice(history.shape[1], min(sample_size, history.shape[1]), replace=False)
            x.append(self.at(history, day, subset))
            y.append(history[day, subset])
        return np.concatenate(x), np.concatenate(y)


def model_set(threads):
    return {
        "linear_regression": make_pipeline(StandardScaler(), Ridge(alpha=1.0)),
        "random_forest": RandomForestRegressor(
            n_estimators=28, max_depth=11, min_samples_leaf=20, max_features=0.65,
            random_state=42, n_jobs=threads,
        ),
        "gradient_boosting": HistGradientBoostingRegressor(
            max_iter=90, max_leaf_nodes=31, min_samples_leaf=50, random_state=42,
        ),
    }


def predict(history, features, cutoff, stride, sample_size, threads, chosen=None, artifact=None):
    names = MODELS if chosen is None else (chosen,)
    training = history[:cutoff]
    forecasts = {}
    for period in (7, 28):
        if f"naive_{period}" in names:
            forecasts[f"naive_{period}"] = np.tile(training[-period:], (HORIZON // period, 1)).T
    estimators = {name: model for name, model in model_set(threads).items() if name in names}
    if not estimators:
        if artifact:
            artifact.with_suffix(".json").write_text(json.dumps({
                "model": chosen, "season_length": int(chosen.rsplit("_", 1)[1]),
                "cutoff_day": cutoff, "strategy": "repeat_last_observed_season",
            }, indent=2) + "\n")
        return forecasts
    x, y = features.train(training, cutoff, stride, sample_size)
    ids = np.arange(history.shape[1])
    for name, model in estimators.items():
        tic = time.monotonic()
        model.fit(x, y)
        if artifact:
            joblib.dump(model, artifact.with_suffix(".joblib"), compress=3)
        state = np.empty((cutoff + HORIZON, len(ids)), dtype=np.float32)
        state[:cutoff] = training
        for day in range(cutoff, cutoff + HORIZON):
            state[day] = np.maximum(0, model.predict(features.at(state, day, ids)))
        forecasts[name] = state[cutoff:].T.copy()
        print(f"d_{cutoff} {name}: {len(y)} training rows, {time.monotonic() - tic:.1f}s", flush=True)
    return forecasts


def group_index(index, keys):
    if not keys:
        return np.zeros(len(index), dtype=np.int32), ["all"]
    labels = index[list(keys)].astype(str).agg("|".join, axis=1)
    codes, names = pd.factorize(labels, sort=True)
    return codes, names


def scales(matrix, history, cutoff):
    result = []
    for first in range(0, matrix.shape[0], 768):
        series = matrix[first:first + 768] @ history[:cutoff].T
        first_positive = np.argmax(series > 0, axis=1)
        counts = cutoff - first_positive - 1
        differences = np.diff(series.astype(np.float64), axis=1)
        mask = np.arange(cutoff - 1) >= first_positive[:, None]
        result.extend(np.divide((np.square(differences) * mask).sum(axis=1), counts,
                                out=np.zeros_like(counts, dtype=float), where=counts > 0))
    return np.asarray(result)


def score(index, history, prices, week_positions, cutoff, forecasts, csv_writer):
    actual_history = history[cutoff - HORIZON:cutoff]
    trailing_prices = prices[week_positions[cutoff - HORIZON:cutoff]]
    missing_positive = int((np.isnan(trailing_prices) & (actual_history > 0)).sum())
    if missing_positive:
        raise ValueError(f"Cannot construct official weights: {missing_positive} positive sales have no price")
    dollars = np.sum(actual_history * np.nan_to_num(trailing_prices), axis=0, dtype=np.float64)
    future = history[cutoff:cutoff + HORIZON].T
    by_model = {name: {"levels": {}} for name in forecasts}
    for (level, keys), expected in zip(LEVELS, COUNTS):
        codes, labels = group_index(index, keys)
        if len(labels) != expected:
            raise ValueError(f"{level}: expected {expected} groups, found {len(labels)}")
        matrix = csr_matrix((np.ones(len(index), dtype=np.int32), (codes, np.arange(len(index)))),
                            shape=(len(labels), len(index)))
        weights = matrix @ dollars / dollars.sum()
        if not np.isclose(weights.sum(), 1):
            raise ValueError(f"Invalid normalized weights at {level}")
        scale = scales(matrix, history, cutoff)
        if ((weights > 0) & (scale == 0)).any():
            raise ValueError(f"{level} contains nonzero-weight series with undefined RMSSE")
        observed = matrix @ future
        if not np.array_equal(observed.sum(axis=0), future.sum(axis=0)):
            raise ValueError(f"Observed totals do not reconcile at {level}")
        for model, prediction in forecasts.items():
            aggregates = matrix @ prediction
            if not np.allclose(aggregates.sum(axis=0), prediction.sum(axis=0, dtype=np.float64),
                               rtol=1e-10, atol=1e-7):
                raise ValueError(f"{model}: forecast totals do not reconcile at {level}")
            error = aggregates - observed
            mse = np.square(error).mean(axis=1)
            rmsse = np.sqrt(np.divide(mse, scale, out=np.zeros_like(mse), where=scale > 0))
            obs_units = observed.sum(axis=1)
            pred_units = aggregates.sum(axis=1)
            series_absolute = np.abs(error).sum(axis=1)
            csv_writer.writerows((cutoff, model, level, label, float(weight), float(divisor),
                                  float(value) if divisor > 0 else "", int(actual), float(predicted), float(abs_error))
                                 for label, weight, divisor, value, actual, predicted, abs_error in
                                 zip(labels, weights, scale, rmsse, obs_units, pred_units, series_absolute))
            by_model[model]["levels"][level] = {
                "series": len(labels), "wrmsse": float(weights @ rmsse),
                "mae": float(np.abs(error).mean()), "wape": float(np.abs(error).sum() / observed.sum()),
                "zero_scale": int((scale == 0).sum()),
                "actual_units": int(obs_units.sum()),
                "forecast_units": float(pred_units.sum()),
                "bias_units": float((pred_units - obs_units).sum()),
                "daily_totals_reconciled": True,
            }
    for result in by_model.values():
        result["wrmsse"] = float(np.mean([level["wrmsse"] for level in result["levels"].values()]))
    return by_model


def price_coverage(index, scheduled_prices, start_day):
    for store in sorted(index["store_id"].unique()):
        store_mask = index["store_id"].to_numpy() == store
        for offset, row in enumerate(scheduled_prices[:, store_mask]):
            missing = int(np.isnan(row).sum())
            yield start_day + offset, store, len(row), missing, missing / len(row)


def forecast_table(index, numbers, suffix):
    result = pd.DataFrame(numbers, columns=[f"F{i}" for i in range(1, HORIZON + 1)])
    ids = index["id"].str.replace("_evaluation$", f"_{suffix}", regex=True)
    result.insert(0, "id", ids)
    return result


def aligned_submission(validation, evaluation, template):
    forecasts = pd.concat((validation, evaluation), ignore_index=True).set_index("id", verify_integrity=True)
    missing = set(template) - set(forecasts.index)
    if missing or len(forecasts) != len(template):
        raise ValueError("Forecast IDs do not match sample_submission.csv")
    return forecasts.loc[template].reset_index()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--origins", type=int, nargs="+", default=[1857, 1885, 1913])
    parser.add_argument("--stride", type=int, default=12)
    parser.add_argument("--samples-per-training-day", type=int, default=1200)
    parser.add_argument("--threads", type=int, default=4)
    parser.add_argument("--revision", default="unspecified")
    args = parser.parse_args()
    if any(not 30 <= origin <= HISTORY_END - HORIZON for origin in args.origins):
        raise ValueError("Backtests need labeled validation dates within d_1–d_1941")
    if not args.origins or min(args.stride, args.samples_per_training_day, args.threads) < 1:
        raise ValueError("Invalid benchmark settings")
    args.output.mkdir(parents=True, exist_ok=False)
    start = time.monotonic()
    index, history, calendar, prices, week_positions, hashes, template = load_inputs(args.archive)
    features = Features(index, calendar, prices, week_positions)
    report = {"source_sha256": hashes, "code_revision": args.revision,
              "benchmark_code_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(), "series": len(index),
              "hierarchy_series": sum(COUNTS), "horizon": HORIZON, "folds": {},
              "training_stride_days": args.stride, "sample_size_per_training_day": args.samples_per_training_day,
              "price_features": PRICE_FEATURES, "method": "Recursive with fixed origin; observed demand only through cutoff",
              "selection": "Lowest average WRMSSE over labeled origins"}
    with threadpool_limits(limits=args.threads), gzip.open(
        args.output / "rmsse_by_series.csv.gz", "wt", newline="", encoding="utf-8"
    ) as data, (args.output / "price_coverage.csv").open("w", encoding="utf-8", newline="") as prices_file:
        writer = csv.writer(data)
        writer.writerow(("origin_day", "model", "level", "series", "weight_within_level", "scale", "rmsse",
                         "actual_28d", "forecast_28d", "absolute_error_28d"))
        prices_writer = csv.writer(prices_file)
        prices_writer.writerow(("origin_day", "forecast_day", "store", "series", "missing_prices", "missing_rate"))
        public = {}
        for cutoff in sorted(set(args.origins)):
            forecasts = predict(history, features, cutoff, args.stride, args.samples_per_training_day, args.threads)
            if cutoff == 1913:
                public = forecasts
            report["folds"][str(cutoff)] = {"first_target_day": cutoff + 1, "last_target_day": cutoff + HORIZON,
                                             "models": score(index, history, prices, week_positions, cutoff,
                                                             forecasts, writer)}
            report["folds"][str(cutoff)]["missing_future_price_cells"] = int(
                np.isnan(prices[week_positions[cutoff:cutoff + HORIZON]]).sum()
            )
            prices_writer.writerows((cutoff, *entry) for entry in
                                    price_coverage(index, prices[week_positions[cutoff:cutoff + HORIZON]], cutoff + 1))
            print(f"d_{cutoff} WRMSSE: " + str({name: round(result["wrmsse"], 5)
                                            for name, result in report["folds"][str(cutoff)]["models"].items()}),
                  flush=True)
            (args.output / "benchmark_progress.json").write_text(json.dumps(report, indent=2) + "\n")
        ranking = {name: float(np.mean([fold["models"][name]["wrmsse"] for fold in report["folds"].values()]))
                   for name in MODELS}
        winner = min(ranking, key=ranking.get)
        if not public:
            public = predict(history, features, 1913, args.stride, args.samples_per_training_day,
                             args.threads, chosen=winner)
        final = predict(history, features, HISTORY_END, args.stride, args.samples_per_training_day,
                        args.threads, chosen=winner, artifact=args.output / "selected_model")[winner]
        prices_writer.writerows((HISTORY_END, *entry) for entry in price_coverage(
            index, prices[week_positions[HISTORY_END:HISTORY_END + HORIZON]], HISTORY_END + 1,
        ))
    if final.shape != (30490, 28) or not np.isfinite(final).all() or (final < 0).any():
        raise ValueError("Invalid shape or values in the final M5 prediction")
    output = forecast_table(index, final, "evaluation")
    output.to_csv(args.output / "forecast_d1942_d1969.csv.gz", index=False, float_format="%.6f")
    validation = forecast_table(index, public[winner], "validation")
    submission = aligned_submission(validation, output, template)
    submission.to_csv(args.output / "m5_submission.csv.gz", index=False, float_format="%.6f")
    with (args.output / "aggregate_accuracy.csv").open("w", encoding="utf-8", newline="") as file:
        metrics = ("series", "wrmsse", "mae", "wape", "actual_units", "forecast_units", "bias_units",
                   "zero_scale", "daily_totals_reconciled")
        by_level = csv.writer(file)
        by_level.writerow(("origin_day", "model", "level", *metrics))
        by_level.writerows((cutoff, model, level, *(scores[key] for key in metrics))
                           for cutoff, fold in report["folds"].items()
                           for model, data in fold["models"].items()
                           for level, scores in data["levels"].items())
    report.update({"mean_wrmsse": ranking, "selected_model": winner,
                   "final_training_cutoff": HISTORY_END, "forecast_start": 1942, "forecast_end": 1969,
                   "forecast_rows": len(output), "submission_rows": len(submission),
                   "validation_submission_training_cutoff": 1913,
                   "evaluation_labels_available": False, "runtime_seconds": round(time.monotonic() - start, 2)})
    (args.output / "benchmark_m5.json").write_text(json.dumps(report, indent=2) + "\n")
    print(f"Selected: {winner}; wrote {len(output)} x {HORIZON} forecasts", flush=True)
    print(args.output.resolve(), flush=True)


if __name__ == "__main__":
    main()

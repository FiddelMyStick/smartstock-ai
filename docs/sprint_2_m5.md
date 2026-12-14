# Sprint 2 M5 Forecasting Benchmark

Sprint 2 evaluated 30,490 product–store series across the 12 levels of the M5 hierarchy. The Airflow run `marwa_sprint2_final` completed both the benchmark and the MLflow publication tasks. The MLflow run ID is `a6ef1359a0254d83a5b0e3dc2715d1cb`.

## Results

| Model | d_1858–d_1885 | d_1886–d_1913 | Public validation d_1914–d_1941 | Mean WRMSSE |
| --- | ---: | ---: | ---: | ---: |
| Seasonal naïve, 28 days | 0.917471 | 0.807400 | 0.837726 | **0.854199** |
| Random forest | 1.013156 | 0.835093 | **0.780277** | 0.876175 |
| Regularized linear regression | 0.967371 | 0.879217 | 0.787283 | 0.877957 |
| Seasonal naïve, 7 days | 0.888939 | 0.922781 | 0.869701 | 0.893807 |
| Histogram gradient boosting | 1.095658 | 0.923227 | 0.823723 | 0.947536 |

The 28-day seasonal baseline had the lowest mean WRMSSE and was selected for the final forecast. The random forest had the lowest WRMSSE on the public validation window. The evaluation-day forecasts use data through d_1941. Actual sales for d_1942–d_1969 were unavailable in the supplied archive, so that horizon has no accuracy score here.

## Protocol

Each fold forecasts 28 days from a fixed cutoff. The model training routine receives demand observations only through that cutoff. Learned models use sampled historical dates and series and update demand history recursively with their own predictions inside each forecast window. Calendar information and the known M5 price schedule supply future covariates. Historical price changes and an explicit historical price-drop indicator use prices before the target date. Missing-price flags distinguish absent prices from numeric zero values in the feature matrix.

Scores use bottom-up aggregation, RMSSE scaling after first nonzero demand, and dollar-sales weights from the 28 days before each cutoff. Every level reconciles to the underlying forecast and actual totals. The verification recomputed the weighted scores from **642,600 series-level rows** and audited **180 level summaries**. Price coverage is available by store and forecast date for the three validation windows and the final forecast. [M5 competition description](https://www.kaggle.com/competitions/m5-forecasting-accuracy/overview/timeline)

## Deliverables and reproduction

- [Run report](../livrables/preuves/sprint2/benchmark_m5.json) and [aggregate accuracy](../livrables/preuves/sprint2/aggregate_accuracy.csv)
- [Series-level RMSSE](../livrables/preuves/sprint2/rmsse_by_series.csv.gz) and [price coverage](../livrables/preuves/sprint2/price_coverage.csv)
- [Template-ordered submission with both 28-day windows](../livrables/preuves/sprint2/m5_submission.csv.gz)
- [Forecast for d_1942–d_1969](../livrables/preuves/sprint2/forecast_d1942_d1969.csv.gz)
- [Verification receipt](../livrables/preuves/sprint2/sprint2_verification.json) and [Airflow task results](../livrables/preuves/sprint2/sprint2_airflow_tasks.json)

Run `smartstock_m5_benchmark` in Airflow with the original M5 archive at `data/experiments/input/m5.zip`. To verify the resulting export, run `python3 scripts/verify_m5_sprint2.py <m5-archive> <run-output-directory>`. The check uses only the Python standard library.

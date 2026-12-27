# Results, status and limits

## Latest rebuilt demo

The following state was observed on the project VM, after migrating into the canonical `smartstock-ai-release` checkout:

| Check | Observed result |
| ----- | ----- |
| Airflow `smartstock_finite_pipeline` | Latest manually triggered run succeeded; all 12 task instances succeeded in 3m 51s (`marwa_sprint3_final`: 12/12 succeeded in 4m 49s). |
| Superset | `SmartStock AI` dashboard and four views (`sales_overview`: 1,913 rows; `products`: 27,400; `forecast_accuracy`: 84; `simulated_inventory`: 100) were visible after provisioning. |
| OpenMetadata | Registration reported 15 tables and 14 lineage edges (updated from 14 tables / 13 edges in the `recette_services.json` snapshot once `quarantine.sales` was registered). |
| CDC stream | Controlled replay produced 20 synthetic events; active Bronze row count stayed constant at 21 across Delta versions 4 â†’ 5 â†’ 7. |
| Final HTTP recette | All 7 services returned HTTP `200` (`fastapi`, `airflow`, `superset`, `grafana`, `prometheus`, `mlflow`, `openmetadata`); 0 browser JS errors. |
| Clean independent reproduction | Rebuilt in an isolated checkout; 191,300 Silver rows remained unique, 20 replay events matched the batch, one invalid row was quarantined, and the 100-series forecast verification completed. |
| Fresh 27 December 2026 reproduction | Repeated the 100-series lakehouse on the merged repository; 191,300 Silver rows remained unique, 20 replay events matched, 1 invalid row was quarantined, and OpenMetadata registered 15 tables and 14 lineage edges. The selected model remained Random Forest and the core metrics matched the prior clean result. |

These are operator-observed VM results from this project session. A successful past run does not imply that services are currently running.

## Recorded analytical results

| Workload | Recorded result | Boundary |
| ----- | ----- | ----- |
| Integrated lakehouse | 191,300 daily rows across 100 `CA_1` product/store series; 191,300 valid Silver rows (202,130 units); 1 deliberately invalid synthetic replay row quarantined; 188,500 complete-feature rows; 100 next-day forecasts (`random_forest`, test MAE `1.1448`, RMSE `2.6595`, WAPE `0.9245`). | Demonstration subset, not all M5 series. |
| Spark scale experiment | 1,913,000 rows across 1,000 series in 137.04 s; sampled peak container memory 4.44 GiB (4.50 GiB limit); 273.70 MiB output (vs. 108.43 s, 3.16 GiB, 28.05 MiB for 100 series). | Separate scale run; not the integrated dashboard dataset. |
| M5 forecasting benchmark | Three chronological 28-day cutoffs (`d1857`, `d1885`, `d1913`), 12 hierarchy levels (42,840 total series), and per-series RMSSE/weighted RMSSE; 642,600 series/fold RMSSE rows and 180 hierarchy/fold rows. | Benchmark is a separate workload from the 100-series lakehouse run. |
| Forecast comparison | Mean WRMSSE `0.854199` for seasonal-naive J-28 (`naive_28`) over the three rolling cutoffs (`sprint2/benchmark_m5.json`, rev. `d28fe9a0`). Random Forest scored `0.780277` on the labeled public validation window `d1914â€“d1941` (fold `1913`). | Different summaries/cutoffs; do not compare them as though they were the same evaluation. |
| M5 output | 30,490 item/store forecasts for `d1942â€“d1969` and a 60,980-row competition-style submission. | The supplied evaluation file has no actual labels for `d1942â€“d1969`, so these forecasts are not scored. |
| Replenishment what-if | For `HOBBIES_1_019` at `CA_1`, the UI suggests 67 units at a 2-day lead time and 95 at 5 days (28-unit simulated shortfall before delivery); exported draft edited from 67 â†’ 71 units. Across 100 series at 4-day lead / 9-day target (12 on hand, 3 on order), the batch scenario suggests 742 units with 10 shortages before delivery. | Simulated scenario; not live operational inventory. |

## Visual evidence figures

All charts below are generated directly from the verified evidence files in `livrables/preuves/` and stored in `livrables/preuves/Images/`.

### M5 Hierarchical Benchmark (Sprint 2)

<img src="../livrables/preuves/Images/01_m5_benchmark_wrmsse.png" alt="M5 hierarchical benchmark WRMSSE" width="100%">

*Source: `livrables/preuves/sprint2/benchmark_m5.json` (`code_revision: d28fe9a0aed7411d6436dac68cea6e9e72121544`, runtime 47.75 s). Note: an earlier roadmap summary cited in `Rapport_technique_SmartStock_AI.pdf` p. 17 reported slightly different tree-model numbers; the Sprint 2 JSON above is the authoritative run that matches both `0.8542` (`naive_28` mean) and `0.7803` (`random_forest` fold `1913`).*

<img src="../livrables/preuves/Images/02_m5_hierarchy_wrmsse_heatmap.png" alt="M5 hierarchy WRMSSE heatmap" width="100%">

*Source: `livrables/preuves/sprint2/aggregate_accuracy.csv` (180 rows = 12 M5 hierarchy levels Ã— 5 models Ã— 3 rolling cutoffs). Boxed cells indicate the lowest mean WRMSSE at each level.*

### Spark Scale & Integrated 100-Series Lakehouse

<img src="../livrables/preuves/Images/03_spark_scale_comparison.png" alt="Spark scale comparison" width="100%">

*Source: `livrables/preuves/roadmap/scale_report.json` (run `261212225255`: Bronze, Silver & Gold timings, sampled `docker stats` peak memory, cumulative disk footprint; all stages exit code `0`, `quarantine_rows: 0`).*

<img src="../livrables/preuves/Images/04_lakehouse_100series_metrics.png" alt="100-series lakehouse forecast metrics" width="100%">

*Source: `livrables/preuves/forecast_metrics_latest.json` (182,800 train / 2,800 validation / 2,800 test rows; `random_forest` selected on validation MAE).*

<img src="../livrables/preuves/Images/05_lakehouse_audit_and_coverage.png" alt="Lakehouse audit and missing price coverage" width="100%">

*Source: `livrables/preuves/pipeline_audit_latest.json` and `livrables/preuves/roadmap/coverage_report.json`. Missing weekly prices account for 16.17% (100 HOBBIES series) and 20.52% (1,000 HOBBIES+HOUSEHOLD series), with zero duplicate business keys.*

### Orchestration, Quality Gate & Reliability (Sprints 3â€“4)

<img src="../livrables/preuves/Images/06_airflow_sprint3_orchestration.png" alt="Airflow Sprint 3 orchestration" width="100%">

*Source: `livrables/preuves/sprint3/final-tasks.json`, `gate-tasks.json`, `gate-evidence.json`, and `gate-checksums.txt`.*

<img src="../livrables/preuves/Images/07_cdc_and_alert_lifecycle.png" alt="CDC idempotence and Prometheus alert lifecycle" width="100%">

*Source: `livrables/preuves/sprint4/cdc-before.json`, `cdc-after-replay.json`, `cdc-after-correction.json`, `cdc-verification.json`, and `alert-lifecycle.json`.*

### Replenishment What-If Interface (Sprint 5)

<img src="../livrables/preuves/Images/08_replenishment_whatif_scenarios.png" alt="Replenishment what-if scenarios" width="100%">

*Source: `livrables/preuves/sprint4/interface-recette.json`, `livrables/preuves/sprint5/interface-recette.json`, and `livrables/Rapport_technique_SmartStock_AI.pdf` p. 17.*

## Evidence map

| Area | Primary evidence files |
| ----- | ----- |
| Integrated lakehouse & audit | `../livrables/preuves/forecast_metrics_latest.json`, `../livrables/preuves/pipeline_audit_latest.json`, `../livrables/preuves/roadmap/audit_bronze_latest.json`, `../livrables/preuves/roadmap/audit_reconciliation_latest.json`, `../livrables/preuves/roadmap/coverage_report.json` |
| M5 benchmark | `../livrables/preuves/sprint2/benchmark_m5.json`, `../livrables/preuves/sprint2/aggregate_accuracy.csv`, `../livrables/preuves/sprint2/price_coverage.csv`, `../livrables/preuves/sprint2/selected_model.json`, `../livrables/preuves/sprint2/mlflow_registration.json`, `../livrables/preuves/sprint2/sprint2_verification.json` |
| Airflow & quality gate | `../livrables/preuves/sprint3/final-tasks.json`, `../livrables/preuves/sprint3/gate-tasks.json`, `../livrables/preuves/sprint3/gate-evidence.json`, `../livrables/preuves/sprint3/gate-checksums.txt`, `../livrables/preuves/sprint3/manifest.json`, `../livrables/preuves/sprint3/verification.json` |
| CDC, monitoring & lineage | `../livrables/preuves/sprint4/cdc-verification.json`, `../livrables/preuves/sprint4/alert-lifecycle.json`, `../livrables/preuves/sprint4/grafana-verification.json`, `../livrables/preuves/sprint4/lineage-verification.json`, `../livrables/preuves/stream_progress_latest.json` |
| Final recette & UI | `../livrables/preuves/recette_finale.json`, `../livrables/preuves/recette_services.json`, `../livrables/preuves/sprint5/interface-recette.json`, `../livrables/preuves/interface_recette.json` |

## Limits

- M5 sales data is historical; inventory on hand, shortfalls, and replenishment orders are simulated what-if examples rather than live store stock.

- Missing weekly prices (`16.17%` on 100 HOBBIES series, `20.52%` on 1,000 series) affect revenue calculations when aggregated without price imputation.

- Evaluation labels for `d1942â€“d1969` are unavailable in the supplied M5 files, so the 30,490 final forecasts are verified for shape/completeness rather than accuracy.

- The 1,000-series Spark run peaked at `4.44 GiB` against a `4.50 GiB` container limit; full 30,490-series Spark lakehouse processing remains outside the VM memory budget.

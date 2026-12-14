# Results, status and limits

## Latest rebuilt demo

The following state was observed on the project VM on 14 December 2026, after migrating into the canonical `smartstock-ai-release` checkout:

| Check | Observed result |
|---|---|
| Airflow `smartstock_finite_pipeline` | Latest manually triggered run succeeded; all 12 task instances succeeded in 3m 51s. |
| Superset | `SmartStock AI` dashboard and four datasets were visible after provisioning. |
| OpenMetadata | Registration reported 15 tables and 14 lineage edges. The catalog includes both `bronze.stream_sales` and `quarantine.sales`. |
| CDC stream | Controlled replay produced 20 synthetic events; Spark logged two merged Kafka micro-batches. |

These are operator-observed VM results from this project session. The screenshots and command output were not added as new Git evidence, and a successful past run does not imply that services are currently running.

## Recorded analytical results

| Workload | Recorded result | Boundary |
|---|---|---|
| Integrated lakehouse | 191,300 daily rows across 100 CA_1 product/store series; 191,300 valid Silver rows; one deliberately invalid synthetic replay row quarantined; 188,500 complete-feature rows; 100 next-day forecasts. | Demonstration subset, not all M5 series. |
| Spark scale experiment | 1,913,000 rows across 1,000 series in 137.04 seconds; sampled peak container memory 4.44 GiB; 273.7 MiB output. | Separate scale run; not the integrated dashboard dataset. |
| M5 forecasting benchmark | Three chronological 28-day cutoffs, 12 hierarchy levels and per-series RMSSE/weighted RMSSE; 642,600 series/fold RMSSE rows and 180 hierarchy/fold rows. | Benchmark is a separate workload from the 100-series lakehouse run. |
| Forecast comparison | Mean WRMSSE 0.854199 for seasonal-naive J-28 over the recorded rolling cutoffs. Random Forest scored 0.780277 on the labeled public validation window d1914–d1941. | Different summaries/cutoffs; do not compare them as though they were the same evaluation. |
| M5 output | 30,490 item/store forecasts for d1942–d1969 and a 60,980-row competition-style submission. | The supplied evaluation file has no actual labels for d1942–d1969, so these forecasts are not scored. |
| Replenishment what-if | For HOBBIES_1_019 at CA_1, the example suggests 67 units at a two-day lead time and 95 at five days, a simulated 28-unit shortfall before delivery. | Assumption-driven demonstration; not operational stock advice. |

Use [Sprint 2 results](sprint_2_m5.md), [Sprint 3 evidence](sprint_3_airflow.md), [Sprint 4 demo](sprint_4_demo.md), [Sprint 5 walkthrough](sprint_5_reapprovisionnement.md), and the JSON/CSV files under `../livrables/preuves/` for detailed methods and evidence.

## Objectives and remaining limits

- The end-to-end batch, CDC, quality, Silver/Gold, forecast, replenishment, BI and catalog path has been rebuilt and observed working.
- The active integrated Spark lakehouse remains bounded to 100 CA_1 series. A 1,000-series scale experiment and a separate full-series M5 forecast benchmark are recorded; full 30,490-series Spark lakehouse ingestion was not run under the VM memory budget.
- M5 replay events are historical synthetic CDC records. They are not live transactions.
- The model is evaluated on a bounded demonstration or the documented benchmark protocol. Results do not establish production forecasting accuracy.
- Stock on hand, coverage and orders are simulated what-if values, not real inventory data or recommendations.
- The committed [final acceptance receipt](../livrables/preuves/recette_finale.json) describes its recorded run. The 14 December clean-rebuild confirmation above was supplied by the operator and has no separate committed screenshot receipt.

## Evidence map

- `livrables/preuves/recette_finale.json`: previously recorded service and acceptance receipts.
- `livrables/preuves/sprint2/` and `livrables/preuves/roadmap/`: benchmark, scale, model and coverage reports.
- `livrables/preuves/sprint3/`: Airflow task states, quality-gate evidence, manifest and business report.
- `livrables/preuves/sprint4/`: CDC correction/replay, lineage and alert lifecycle receipts.
- `livrables/preuves/sprint5/`: browser acceptance receipt for replenishment UI.

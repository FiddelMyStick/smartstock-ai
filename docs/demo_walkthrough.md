# Demo walkthrough

Use this order for a short live demonstration. The demo uses public historical M5 data and synthetic replay events. Describe all forecasts and stock quantities as academic outputs or simulated what-if estimates.

## 1. Show the end-to-end run

Open Airflow (`http://localhost:8080`) and select `smartstock_finite_pipeline`. Show the successful run and its task graph. Explain the stages in order: source preflight, M5 Bronze ingestion, Bronze audit, quality/quarantine and Silver reconciliation, Gold tables, forecast features, model evaluation, replenishment publication, publication audit, Superset publication, and final report.

If time allows, show one task log and the report/manifest under `data/lakehouse/reports/`. Point out that retries and stage outputs make a run diagnosable. Do not imply that a successful historical run means the services are currently up.

## 2. Follow one data product

Open OpenMetadata (`http://localhost:8585`) and browse `smartstock.lakehouse`. Show Bronze batch and stream, the quarantined invalid example, Silver, and a Gold forecast or replenishment table. Use the lineage view to trace a Gold result back to upstream tables. The full rebuilt registration reported 15 tables and 14 lineage edges.

The CDC records are replayed historical M5 events, not live store transactions. The deliberately negative synthetic quantity demonstrates quality rejection; it is excluded from valid Silver output and kept with its reason in quarantine.

## 3. Show the business views

Open the SmartStock UI (`http://localhost:8501/`) for the business overview, then `/inventory` for simulated risk and replenishment. Select HOBBIES_1_019 at CA_1 and compare two- and five-day lead-time assumptions. The example changes the suggested quantity from 67 to 95 and shows a simulated 28-unit shortfall before delivery. Prepare a draft and export its CSV if demonstrating the interaction.

Open Superset (`http://localhost:8088/superset/dashboard/smartstock-ai/`) and show its published sales, price-coverage, product/category and forecast datasets. Explain that it reads published BI views rather than querying Spark interactively.

## 4. Show platform health and experiment tracking

- Grafana (`http://localhost:3000`): service probes, pipeline and alert panels.
- Prometheus (`http://localhost:9090`): the underlying probe/alert state.
- MLflow (`http://localhost:5000`): forecast run parameters, metrics and selected artifact.
- Spark master (`http://localhost:8081`): cluster status, if forwarded.

## Claims to keep precise

- Integrated Spark demonstration: 100 CA_1 product/store series.
- Separate Spark scale evidence: 1,000 series.
- Separate M5 forecasting benchmark: 30,490 series with its own evaluation protocol.
- Full 30,490-series Spark lakehouse ingestion was not run.
- The d1942–d1969 forecast horizon has no actual labels in the supplied evaluation file.
- Replenishment and on-hand stock are simulated; no order is sent to a retailer.

For metric definitions and evidence paths, see [results](results.md) and the linked sprint reports.

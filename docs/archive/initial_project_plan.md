# Archived initial plan

> Historical planning document. The completed project, current results and reproducible operating instructions are documented in [README](../../README.md), [results](../results.md), [operations](../OPERATIONS.md) and [rebuild](../REBUILD.md). This file records the original seven-day plan and is not the current source of project status.

## Goal

Deliver a reproducible academic Big Data demo by 13 December 2026. A reviewer should be able to start the documented services, load sample M5 data, observe one simulated sale travel through CDC and Kafka into the lakehouse, inspect business KPIs, compare demand forecasts, and see service health. Document simulated inputs and system limits honestly.

## Current status (7 December)

- VM access confirmed: Ubuntu 26.04, Docker 29.1.3, Compose 2.40.3, 12 vCPUs and about 19 GiB available to the VM. Root filesystem shows about 54 GiB free; sufficient for the bounded sample.
- Project source and three required M5 CSVs are staged on the VM under `/home/archer/projects/smartstock-ai/`.
- Batch M5 Bronze, Great Expectations, Silver reconciliation, and quarantine completed. Verified output: 191,300 valid Silver rows and one quarantined synthetic negative quantity.
- PostgreSQL, Kafka, Debezium Connect, and Spark Structured Streaming were exercised end to end. Kafka contains 21 controlled replay events; the stream sink consumes the Debezium `payload.after` envelope into its separate Delta table.
- Gold daily facts, product/store/calendar dimensions, and 188,500 rows with complete 28-day feature history were built.
- The chronological 28-day model comparison is tracked in MLflow. Current MAE: lag-7 baseline 1.336, Linear Regression 1.139, Random Forest 1.143; Linear Regression selected. Forecast and simulated-risk Delta outputs and a dashboard report are present.
- A read-only FastAPI dashboard is running on VM loopback port 8501; MLflow is on loopback port 5000. Use SSH tunneling for access.
- Airflow's `smartstock_finite_pipeline` DAG ran successfully through M5 ingest, quality/Silver, Gold and forecast; it uses finite DockerOperator jobs and does not wait on the continuous stream.
- Prometheus/Blackbox/Grafana are running; Grafana health is OK, the provisioned SmartStock Service Health dashboard loads four panels, and all six HTTP/TCP targets (dashboard, MLflow, Spark UI, Kafka Connect, PostgreSQL and Kafka) report healthy in Prometheus.
- The Spark worker has 4 GiB of executor memory. Pause the streaming executor before heavier finite Silver/Gold/ML jobs; resume it afterwards. Kafka and the stream checkpoint preserve replay progress.

## Requirements from the brief

- M5 historical sales, calendar and price data; reshape sales to product/store/date rows.
- PostgreSQL replay source, Debezium/Kafka Connect, Kafka topic `smartstock.sales`, and Spark Structured Streaming.
- Delta Lake Bronze/Silver/Gold, Great Expectations validation and quarantine, and batch/stream reconciliation without double counting.
- Spark SQL fact/dimension analytics; Spark MLlib Linear Regression and Random Forest compared with a 7-day naive baseline using a chronological split; log runs in MLflow.
- Airflow for finite jobs (never wait for a continuous stream); Superset for business views; Prometheus/Grafana for platform health.
- Catalog/metadata, security controls, RGPD/data-governance note, Docker Compose, README, report, presentation, live demo and contribution record.
- Stock levels are simulated, and the brief explicitly says no real customer data or real stock is available.

## Seven-day schedule (6–13 December)

| Day | Exit criterion | Status |
|---|---|---|
| 1 | Confirm professor constraints; repository, data access, architecture contracts, Docker/Compose baseline and M5 subset defined. | Complete |
| 2 | Batch M5 ingestion writes reproducible Bronze Delta tables; PostgreSQL replay inserts one event. | Complete |
| 3 | Debezium emits replay events to Kafka; streaming consumer lands them in Bronze; invalid row is visible in quarantine. | Complete |
| 4 | Silver/Gold transformations and fact/dimensions; reconciliation checked against source totals. | Complete |
| 5 | MLlib baseline/model comparison with time-based split and MLflow run artifacts. | Complete |
| 6 | Airflow orchestration, dashboard compatibility, focused service monitoring, table catalog and governance notes. | Airflow and monitoring complete; catalog/governance docs added |
| 7 | Fresh-start rehearsal, integration fixes, report/slides/contribution notes, live demo plus backup evidence. | Remaining |

## Work split

| Owner | Main responsibility | Integration contract |
|---|---|---|
| Person 1 | Rehearse Compose startup, confirm CDC/replay/checkpoint behavior, add finite-job orchestration | Use the stable source schema and separate Bronze paths; pause stream for heavy jobs on the small worker. |
| Person 2 | Review feature/holdout definitions, model metrics, and report interpretation | Re-run the same date split if sample/code changes; log all candidate metrics to MLflow. |
| Person 3 | Review dashboard, catalog/governance, presentation/report and contribution record; add monitoring if time allows | Keep simulated stock labels explicit and cite the measured evaluation window. |

Everyone reviews the shared schema, integrates daily, and participates in the final demo. Choose owners by availability/strength; these are role suggestions, not document requirements.

## Architecture and practical limits

Use the 12-vCPU / about-21-GiB VM as the integration host. The VM currently reports a 73-GiB root filesystem with about 57 GiB free, despite the 150-GiB NVMe allocation; the free space is adequate for the sampled demo, and we can expand the filesystem later if full-data experiments need it. Start with a small M5 subset and Compose profiles so only the current stage's services consume RAM. Keep one explicit event key (`event_id` based on the business key), event timestamp, ingestion timestamp, and replay/batch origin. Make writes idempotent. Store persistent volumes under the NVMe-backed project directory, not inside ephemeral containers.

Keep the Lambda idea visible but bounded: batch and streaming both land to Bronze, use the same normalization rules for Silver, and reconcile into Gold by stable business key and event identity. The stream consumer is a persistent service; Airflow runs finite batch/maintenance tasks.

## Governance and security deliverable

- Data inventory: M5 public/synthetic source, fields, owner, purpose, retention and lineage for each Bronze/Silver/Gold table.
- Label stock and replayed events as simulated; never imply a live retailer feed or measured physical inventory.
- No names, customer identifiers, credentials or unnecessary personal data. Document minimization, purpose limitation, access, retention and deletion approach; make no certification claim.
- Keep secrets in ignored environment files; commit only `.env.example`. Restrict host port exposure, use service-network access where possible, document demo credentials, and do not expose admin UIs to the public internet.
- Add basic access-role notes and a catalog entry for core tables. A full DataHub/OpenMetadata stack is optional if it jeopardizes the integrated demo; a lightweight documented catalog is the fallback.

## Demo acceptance checklist

- [ ] One documented startup path works from a clean checkout.
- [x] Bounded sample history loads into Delta Bronze and transforms through Silver to Gold.
- [x] PostgreSQL replay events appear in Kafka and stream Bronze; batch and stream reconcile by event ID.
- [x] A deliberately invalid row is quarantined with a quality report.
- [x] Batch/stream reconciliation preserves 191,300 unique sample rows.
- [x] MLlib compares both model candidates and the lag baseline on dates later than training dates; metrics and selected model are logged.
- [x] Airflow DAG finishes without waiting for the stream service.
- [x] Review dashboard/monitoring scope against the brief. FastAPI business dashboard and Grafana health dashboard are deployed. Superset has not been deployed; add it only if the assessor specifically requires it after the core rehearsal.
- [ ] Simulated stock-risk is clearly identified and traceable to assumptions.
- [x] README, architecture and data-governance notes are present.
- [ ] Report, slides and individual contribution record are prepared.

## Priority order if time gets tight

1. End-to-end ingest → Delta → SQL/ML → explainable dashboard.
2. Demonstrable CDC event and idempotent reconciliation.
3. Airflow and MLflow evidence.
4. Quality/quarantine and reproducibility.
5. Monitoring, security/governance, and lightweight catalog.
6. Polish, full dataset scale, extra alerting, and full catalog product deployment.

Do not claim a model beat the baseline unless measured results show it. Reduce data volume or services before removing the visible end-to-end path.

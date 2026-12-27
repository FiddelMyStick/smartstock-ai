# Script guide

Run repository scripts from the checkout root unless a script's description says otherwise. Lifecycle scripts read `.env` and require Docker Compose v2.

## Lifecycle scripts

| Script | Purpose |
|---|---|
| `scripts/stack-up.sh` | Starts the main SmartStock services and starts the configured OpenMetadata catalog stack. It uses `SMARTSTOCK_COMPOSE_PROJECT`, `SMARTSTOCK_CATALOG_PROJECT` and `SMARTSTOCK_CATALOG_OVERLAY` from `.env`. |
| `scripts/stack-status.sh` | Shows container status for the same main and catalog projects selected by `.env`. |
| `scripts/stack-down.sh` | Stops the selected main and catalog projects without deleting volumes or stopping unrelated Docker containers. |

Normal setup:

```bash
cp .env.example .env
chmod 600 .env
chmod +x scripts/stack-up.sh scripts/stack-status.sh scripts/stack-down.sh
./scripts/stack-up.sh
./scripts/stack-status.sh
```

Stop the stack:

```bash
./scripts/stack-down.sh
./scripts/stack-status.sh
```

Do not use `docker compose down -v` for routine shutdown. It deletes persistent volumes and can destroy reproducible lakehouse state.

## Pipeline and platform scripts

| Script | Purpose |
|---|---|
| `scripts/register_connector.py` | Creates or updates the Debezium PostgreSQL connector through Kafka Connect. |
| `scripts/replay_m5_sales.py` | Replays controlled M5-style PostgreSQL inserts and optionally injects the deliberate invalid sale. |
| `scripts/verify_cdc_correction.py` | Verifies CDC replay, correction and restoration behavior in an isolated runtime. |
| `scripts/benchmark_m5.py` | Runs the offline 28-day M5 benchmark and writes benchmark metrics. |
| `scripts/scale_m5.py` | Runs bounded 100/1,000-series Spark scale experiments and collects resource measurements. |
| `scripts/scale_coverage.py` | Checks scale-output coverage, uniqueness and key completeness. |
| `scripts/register_m5.py` | Records the selected M5 benchmark model and reports in MLflow. |
| `scripts/publish_bi.py` | Publishes Gold evidence into transactional PostgreSQL BI views. |
| `scripts/provision_superset.py` | Creates or updates the Superset datasets and SmartStock dashboard. |
| `scripts/catalog_openmetadata.py` | Registers Delta Lake tables and lineage in OpenMetadata. |
| `scripts/check_grafana_dashboard.py` | Prints provisioned Grafana dashboard state without exposing credentials. |
| `scripts/ensure_grafana_password.py` | Adds a random Grafana password to the ignored `.env` when absent. |
| `scripts/trace_airflow_stage.py` | Runs and receipts a stage while recording input/output metadata. |
| `scripts/finalize_airflow_run.py` | Builds the final stage manifest and business summary for an Airflow run. |

## Verification scripts

| Script | Purpose |
|---|---|
| `scripts/verify_clean_reproduction.py` | Reconciles source CSVs with Bronze, Silver, Gold, forecasts and quarantined replay data. |
| `scripts/verify_sprint3.py` | Verifies successful Sprint 3 tasks and the expected quality-gate rejection evidence. |
| `scripts/verify_m5_sprint2.py` | Compares Sprint 2 benchmark exports against M5 submission, RMSSE and coverage inputs. |

The clean-reproduction verifier is designed for the Spark image:

```bash
docker run --rm --network none --memory 1600m \
  -v "$PWD/data:/opt/smartstock/data:ro" \
  -v "$PWD/scripts:/opt/smartstock/scripts:ro" \
  --entrypoint python3 smartstock-spark:4.0.1-delta4.0.0 \
  /opt/smartstock/scripts/verify_clean_reproduction.py
```

## Data and secret boundaries

- `data/` is runtime state and is Git-ignored.
- `.env` contains credentials and is Git-ignored. Never commit it.
- `livrables/preuves/` contains reproducibility evidence and historical measurements.
- `livrables/preuves/Images/` contains result figures embedded in result documents.

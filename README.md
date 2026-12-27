# SmartStock AI

SmartStock AI is an academic big data demonstration built around the public M5 Walmart sales dataset. It combines Spark and Delta Lake, PostgreSQL change data capture (CDC), Debezium and Kafka, Airflow, MLflow, Superset, a FastAPI business interface, Prometheus/Grafana, and an OpenMetadata catalog. Its stock and replenishment values are simulated what-if estimates; the system does not connect to a retailer or represent physical inventory.

## Current result

The rebuilt project was operator-verified, the latest Airflow run completed with all 12 task instances successful; the Superset dashboard and four datasets were visible; OpenMetadata registration reported 15 tables and 14 lineage edges. These are VM observations supplied during the project session, not a guarantee that the VM is currently running. See [results and limitations](docs/results.md).

The integrated lakehouse path is intentionally bounded to 100 CA_1 product/store series. Separate experiments cover 1,000-series Spark processing and the 30,490-series M5 forecasting benchmark. Full 30,490-series Spark lakehouse ingestion was not run (Due to the lack of raw performance). Forecast and inventory outputs are demonstrations, not production recommendations).

## Quick start

Use Linux with Docker Engine and Docker Compose v2. Copy `.env.example` to `.env`, set unique credentials and a strong Superset secret key, set `SMARTSTOCK_PROJECT_DIR` to the absolute path of this checkout, then restrict the file with `chmod 600 .env`. Put the M5 inputs in `data/raw/m5/`. The batch path requires `sales_train_validation.csv`, `calendar.csv`, and `sell_prices.csv`; the full benchmark also uses `sales_train_evaluation.csv` and optionally `data/experiments/input/m5.zip`.

```bash
cp .env.example .env   # only when .env does not already exist
chmod 600 .env
mkdir -p data/raw/m5 data/lakehouse data/checkpoints data/airflow data/mlflow
chmod 1777 data/lakehouse data/checkpoints data/airflow data/mlflow
chmod +x scripts/stack-up.sh scripts/stack-down.sh scripts/stack-status.sh
./scripts/stack-up.sh
./scripts/stack-status.sh
```

See [operations](docs/OPERATIONS.md) for access, run and shutdown guidance, and [rebuild](docs/REBUILD.md) for the full end-to-end reproduction sequence. Do not run `docker compose down -v` during normal operation.

The scripts deliberately require `.env` so routine lifecycle commands cannot guess or stop another Compose project. The default names are `smartstock-ai` and `smartstock-ai-catalog`; for an isolated copy, set `SMARTSTOCK_COMPOSE_PROJECT`, `SMARTSTOCK_CATALOG_PROJECT`, `SMARTSTOCK_DOCKER_NETWORK` and `SMARTSTOCK_CATALOG_OVERLAY` in `.env`. See [the script guide](docs/SCRIPTS.md) for every command and [operations](docs/OPERATIONS.md) for shutdown examples.

## Documentation

- [Architecture and data contracts](docs/architecture.md): layers, event identity, model and simulated stock assumptions.
- [Data catalog](docs/catalog.md): dataset grain, keys, producers and quality notes.
- [Governance and security](docs/governance.md): data classification, access, quality and retention.
- [Access and credentials](docs/access.md): account names and `.env` variable mapping. Real secrets stay in the ignored `.env` file or a password manager; never commit them.
- [Results and limitations](docs/results.md): metrics, accepted scope and evidence map.
- [Operations](docs/OPERATIONS.md): setup, service URLs, logs, backup and shutdown.
- [Script guide](docs/SCRIPTS.md): purpose and usage of the lifecycle, verification and pipeline scripts.
- [Clean rebuild](docs/REBUILD.md): reproduce the lakehouse, CDC demo, dashboards and catalog from a fresh checkout.
- [Demo walkthrough](docs/demo_walkthrough.md): suggested UI presentation order.

Detailed sprint notes and acceptance artifacts are retained under `docs/sprint_*.md` and `livrables/preuves/`.

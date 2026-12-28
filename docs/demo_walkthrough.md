# Demo walkthrough

Use this order for a short live demonstration. The demo uses public historical M5 data and synthetic replay events. Describe all forecasts and stock quantities as academic outputs or simulated what-if estimates.

## Prepare the live VM

Use the CLI for a repeatable sequence:

```bash
cd /home/archer/smartstock-ai
./scripts/stack-status.sh
./scripts/stack-up.sh
./scripts/stack-status.sh
```

GUI alternative:

1. Open VS Code in `/home/archer/smartstock-ai`.
2. Open a terminal.
3. Run `./scripts/stack-up.sh`.
4. Use `./scripts/stack-status.sh` to confirm that the service containers are running.
5. Open the SSH-forwarded browser URLs below.

Before a demo, confirm Docker DNS and data counts:

```bash
docker exec smartstock-ai-airflow-1 getent hosts mlflow-server spark-master spark-worker
docker exec smartstock-ai-kafka-connect-1 curl -fsS \
  http://localhost:8083/connectors/smartstock-sales-postgres/status

## Why only one new day is visible

A direct PostgreSQL insert is deliberately a one-row controlled CDC demonstration. The command below inserts or updates exactly one business key:

- date: `2016-04-25`
- store: `CA_1`
- product: `HOBBIES_1_019`
- quantity: `15`

It does not ask the M5 generator to create a week or additional series. It is not an M5 sales prediction. It is a synthetic replay event inserted into the PostgreSQL change-log source.

The M5 data already contains its large historical scope:

- 100 product/store series: `100 × 1,913` dates = `191,300` integrated demo rows
- full M5 archive: `30,490` product/store series
- each full-series row is a distinct combination of store and product, not a separate day

A whole week can be demonstrated with seven synthetic inserts, but each insert must have a distinct business key and `event_id`. The existing replay helper already provides the safer method: it selects 20 real historical M5 rows from Batch Bronze and replays them into PostgreSQL. Use that for a reproducible demo instead of manually inventing a batch.
```

## 1. Show the end-to-end run

CLI trigger:

```bash
docker compose -p smartstock-ai stop spark-streaming
docker compose -p smartstock-ai --profile '*' run --rm -T spark-batch
docker compose -p smartstock-ai --profile '*' up -d spark-streaming
docker compose -p smartstock-ai --profile '*' run --rm -T \
  -e REPLAY_EVENTS=20 \
  -e REPLAY_DELAY_SECONDS=0 \
  -e REPLAY_INJECT_INVALID=true \
  spark-replay
docker compose -p smartstock-ai stop spark-streaming
docker compose -p smartstock-ai --profile '*' exec -T airflow \
  airflow dags trigger smartstock_finite_pipeline
```

GUI trigger:

1. Open Airflow at `http://localhost:8080`.
2. Open `smartstock_finite_pipeline`.
3. Confirm the previous run is not active.
4. Use the play-button menu and choose **Trigger DAG**.
5. Refresh Graph view and wait for all tasks to become green.
6. Open `train_forecast` or `publish_superset` if explaining retries or publication.

Open Airflow (`http://localhost:8080`) and select `smartstock_finite_pipeline`. Show the successful run and its task graph. Explain the stages in order: source preflight, M5 Bronze ingestion, Bronze audit, quality/quarantine and Silver reconciliation, Gold tables, forecast features, model evaluation, replenishment publication, publication audit, Superset publication, and final report.

If time allows, show one task log and the report/manifest under `data/lakehouse/reports/`. Point out that retries and stage outputs make a run diagnosable. Do not imply that a successful historical run means the services are currently up.

## 2. Follow one data product

Open OpenMetadata (`http://localhost:8585`) and browse `smartstock.lakehouse`. Show Bronze batch and stream, the quarantined invalid example, Silver, and a Gold forecast or replenishment table. Use the lineage view to trace a Gold result back to upstream tables. The full rebuilt registration reported 15 tables and 14 lineage edges.

The CDC records are replayed historical M5 events, not live store transactions. The deliberately negative synthetic quantity demonstrates quality rejection; it is excluded from valid Silver output and kept with its reason in quarantine.

## 3. Show the business views

Open the SmartStock UI (`http://localhost:8501/`) for the business overview, then `/inventory` for simulated risk and replenishment. Select HOBBIES_1_019 at CA_1 and compare two- and five-day lead-time assumptions. The example changes the suggested quantity from 67 to 95 and shows a simulated 28-unit shortfall before delivery. Prepare a draft and export its CSV if demonstrating the interaction.

Open Superset (`http://localhost:8088/superset/dashboard/smartstock-ai/`) and show its published sales, price-coverage, product/category and forecast datasets. Explain that it reads published BI views rather than querying Spark interactively.

If a fresh browser session is needed, open the Superset login and use the `admin` account with `SMARTSTOCK_SUPERSET_ADMIN_PASSWORD` from the host `.env`. For an existing Superset metadata volume, preserve the matching `SUPERSET_SECRET_KEY`; changing the key while keeping encrypted metadata requires removing `smartstock-ai_smartstock-superset-home` and reprovisioning.

## 4. Show platform health and experiment tracking

- Grafana (`http://localhost:3000`): service probes, pipeline and alert panels.
- Prometheus (`http://localhost:9090`): the underlying probe/alert state.
- MLflow (`http://localhost:5000`): forecast run parameters, metrics and selected artifact.
- Spark master (`http://localhost:8081`): cluster status, if forwarded.

CLI health check:

```bash
for url in \
  http://127.0.0.1:8501/health \
  http://127.0.0.1:8080/api/v2/monitor/health \
  http://127.0.0.1:8088/health \
  http://127.0.0.1:3000/api/health \
  http://127.0.0.1:9090/-/healthy \
  http://127.0.0.1:5000/health \
  http://127.0.0.1:8083/connectors \
  http://127.0.0.1:8081/; do
  curl -sS -o /dev/null -w '%{http_code} %{url_effective}\n' "$url"
done
```

## Claims to keep precise

- Integrated Spark demonstration: 100 CA_1 product/store series.
- Separate Spark scale evidence: 1,000 series.
- Separate M5 forecasting benchmark: 30,490 series with its own evaluation protocol.
- Full 30,490-series Spark lakehouse ingestion was not run.
- The d1942–d1969 forecast horizon has no actual labels in the supplied evaluation file.
- Replenishment and on-hand stock are simulated; no order is sent to a retailer.

For metric definitions and evidence paths, see [results](results.md) and the linked sprint reports.

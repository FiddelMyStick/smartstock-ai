# Reproduce the integrated demo

This procedure starts from a clean checkout and creates fresh local runtime state. It does not delete or import existing Docker volumes. Run commands on Linux from the repository root. Keep `.env` and `data/` outside Git; consult [access](access.md) for account mapping and [operations](OPERATIONS.md) for URLs and service management.

## 1. Prepare local configuration and inputs

Install Docker Engine and Docker Compose v2. Copy the example environment file only if a configured `.env` does not already exist. Set unique values, including credentials that match the local service accounts. Set `SMARTSTOCK_PROJECT_DIR` to the absolute path of this checkout (the path returned by `pwd`); Airflow mounts this host path into its task containers. Restrict access to the file:

```bash
cp .env.example .env   # skip if .env already exists
chmod 600 .env
```

OpenMetadata's `OPENMETADATA_PASSWORD` must match the account's current password. On a fresh local deployment, sign in with the documented bootstrap account, change its password in the UI, and store the matching value in `.env` before running catalog registration.

Place M5 inputs in `data/raw/m5/`:

- Required for the integrated pipeline: `sales_train_validation.csv`, `calendar.csv`, and `sell_prices.csv`.
- Required for the full forecasting benchmark: `sales_train_evaluation.csv`; `data/experiments/input/m5.zip` is optional if the benchmark DAG uses the archive.

Prepare runtime directories and verify the source files before starting:

```bash
mkdir -p data/lakehouse data/checkpoints data/airflow data/mlflow data/experiments
chmod 1777 data/lakehouse data/checkpoints data/airflow data/mlflow data/experiments
test -s data/raw/m5/sales_train_validation.csv
test -s data/raw/m5/calendar.csv
test -s data/raw/m5/sell_prices.csv
```

## Start modes: preserve state or reproduce from zero

Normal restart preserves the Docker volumes and existing Lakehouse state:

```bash
./scripts/stack-up.sh
./scripts/stack-status.sh
```

For a genuinely fresh reproduction, stop the project and remove only project-named volumes:

```bash
docker compose -p smartstock-ai --project-directory "$PWD" \
  -f docker-compose.yml -f docker/bi-compose.yml \
  --profile '*' down --volumes --remove-orphans
```

Remove the separate catalog data only when a fresh OpenMetadata catalog is intended:

```bash
docker compose -p smartstock-ai-catalog --project-directory "$PWD" \
  -f data/openmetadata/upstream.yml -f docker/openmetadata.local.yml \
  down --volumes --remove-orphans
```

Do not run a global `docker volume prune`. It can affect unrelated containers and projects.

## 2. Provision the pinned catalog definition

OpenMetadata's upstream Compose definition is a local runtime input and is excluded from Git. Download the pinned version and verify it before startup:

```bash
mkdir -p data/openmetadata
curl --fail --location \
  https://github.com/open-metadata/OpenMetadata/releases/download/1.12.6-release/docker-compose-postgres.yml \
  -o data/openmetadata/upstream.yml
echo '6a1c1c9646bca4ed8e8d17ae818be1182903819647633ad4e51a9d5e12cc21ef  data/openmetadata/upstream.yml' \
  | sha256sum --check
```

If the hash check fails, stop and do not launch the catalog with that file. Verify HTTPS access to Maven Central before running Spark jobs:

```bash
curl -I --max-time 10 https://repo.maven.apache.org/maven2/
```

Spark resolves Delta and Kafka connector packages at runtime. If Maven Central is unreachable and the required artifacts are not cached, Spark tasks can stall or fail even when Docker services are healthy.

## 3. Start the services and CDC consumer

```bash
chmod +x scripts/stack-up.sh scripts/stack-status.sh scripts/stack-down.sh
./scripts/stack-up.sh
./scripts/stack-status.sh
```

Confirm the required services are healthy, including PostgreSQL, Kafka, Kafka Connect, Spark, Airflow, the dashboard and OpenMetadata. `stack-up.sh` starts the long-running Spark streaming consumer; it may initially be idle while waiting for CDC events.

## 4. Seed Bronze and replay controlled CDC events

On a fresh checkout, the replay reads the batch Bronze Delta table. First stop the streaming consumer to free Spark resources, seed the batch Bronze table, then restart the consumer:

```bash
docker compose -p smartstock-ai stop spark-streaming
docker compose -p smartstock-ai --profile '*' run --rm -T spark-batch
docker compose -p smartstock-ai --profile '*' up -d spark-streaming
```

With the streaming consumer running, publish 20 replayed M5 events plus one deliberately invalid synthetic negative-quantity record:

```bash
docker compose -p smartstock-ai --profile '*' run --rm -T \
  -e REPLAY_EVENTS=20 \
  -e REPLAY_DELAY_SECONDS=0 \
  -e REPLAY_INJECT_INVALID=true \
  spark-replay
```

Wait for the stream consumer to log `Merged Kafka micro-batch` and confirm the Bronze table exists:

```bash
docker compose -p smartstock-ai logs --since=5m spark-streaming | grep 'Merged Kafka micro-batch'
test -d data/lakehouse/bronze/stream_sales/_delta_log
```

Stop the streaming consumer before the finite DAG runs, preventing concurrent writers while the DAG reconciles Bronze into Silver:

```bash
docker compose -p smartstock-ai stop spark-streaming
```

## 5. Run the finite Airflow pipeline

Trigger a new run from the VM:

```bash
docker compose -p smartstock-ai --profile '*' exec -T airflow \
  airflow dags trigger smartstock_finite_pipeline
```

In Airflow, open `smartstock_finite_pipeline` and wait for the new run to show **Success** with all task instances green. If it fails, inspect the failed task's logs before retrying. Do not trigger another run while one is still active.

The DAG ingests M5 batch data, audits Bronze, validates and reconciles batch/stream inputs, builds Gold data and features, evaluates/publishes forecasts and simulated replenishment outputs, audits publication, and publishes BI views when `SMARTSTOCK_AIRFLOW_PUBLISH_BI=true`.

## 6. Provision the BI dashboard and data catalog

After Airflow succeeds, provision Superset's database connection, datasets, charts and dashboard. This is repeatable:

```bash
docker compose -p smartstock-ai \
  -f docker-compose.yml -f docker/bi-compose.yml \
  run --rm bi-dashboard
```

Register the Delta schemas, tables and lineage in OpenMetadata. The value in `.env` must match the current `admin@open-metadata.org` account password:

```bash
docker compose -p smartstock-ai --profile catalog run --rm catalog-register
```

Inspect Airflow at port 8080, Superset at 8088, OpenMetadata at 8585, Grafana at 3000, and the SmartStock UI at 8501 via an SSH tunnel. Expected catalog output for the full demonstration is 15 tables and 14 lineage edges; actual output is limited to Delta tables that exist.

## 7. Verify and preserve evidence

- Airflow: newest run is successful and stage receipts/business report exist under `data/lakehouse/reports/`.
- Superset: the `SmartStock AI` dashboard loads its charts from the published views.
- OpenMetadata: `smartstock.lakehouse` contains Bronze, Silver, quarantine and Gold tables with lineage.
- Grafana: provisioned health and pipeline dashboards load; Prometheus history builds as probes run.
- Git: `.env`, M5 files, Delta tables, checkpoints, database state and model artifacts remain ignored. Never run `docker compose down -v` as routine cleanup.

For measured results and limits, see [results](results.md). For the suggested presentation order, see [demo walkthrough](demo_walkthrough.md).

## Troubleshooting a fresh or reused deployment

### CDC password authentication failure

If Kafka Connect reports `password authentication failed for user "smartstock_cdc"` or replay fails for `smartstock_replay`, an existing PostgreSQL volume retained an older role password. `source-credential-sync` now synchronizes both source roles when Compose starts:

```bash
docker compose -p smartstock-ai --profile '*' run --rm -T source-credential-sync
docker compose -p smartstock-ai --profile '*' run --rm -T connector-register
```

If synchronization is not available on an older checkout, update the live roles explicitly:

```bash
set -a
source .env
set +a

docker exec smartstock-ai-postgres-source-1 psql \
  -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" \
  -c "ALTER ROLE $POSTGRES_CDC_USER WITH LOGIN REPLICATION PASSWORD '$POSTGRES_CDC_PASSWORD';" \
  -c "ALTER ROLE $POSTGRES_APP_USER WITH LOGIN PASSWORD '$POSTGRES_APP_PASSWORD';"
```

### Spark cannot resolve its hostname

If Spark logs contain `UnknownHostException`, start from this checkout and recreate the cluster services:

```bash
docker compose -p smartstock-ai --profile '*' up -d --force-recreate spark-master spark-worker
docker compose -p smartstock-ai logs --tail=80 spark-master
docker compose -p smartstock-ai logs --tail=80 spark-worker
```

The Compose services set `SPARK_LOCAL_HOSTNAME` to `spark-master` and `spark-worker`.

### MLflow or Dashboard network DNS failure

If a DockerOperator task cannot resolve `mlflow-server`, recreate network-attached services:

```bash
./scripts/stack-up.sh
docker compose -p smartstock-ai --profile '*' up -d --force-recreate mlflow-server dashboard superset
docker exec smartstock-ai-airflow-1 getent hosts mlflow-server spark-master spark-worker
```

Then clear only the failed task in Airflow rather than rerunning every successful upstream task.

### Superset invalid decryption key

This occurs when `.env` changed `SUPERSET_SECRET_KEY` while an existing `smartstock-superset-home` volume retained encrypted metadata. For a fresh reproduction:

```bash
docker rm -f smartstock-ai-superset-1
docker volume rm smartstock-ai_smartstock-superset-home
docker compose -p smartstock-ai --profile '*' up -d superset
```

For an existing deployment, keep the same `SUPERSET_SECRET_KEY` or intentionally reset and reprovision Superset. Never keep stale encrypted metadata with a different key.

### BI publisher password mismatch

Synchronize reused BI roles:

```bash
set -a
source .env
set +a

docker exec smartstock-ai-bi-db-1 psql \
  -v ON_ERROR_STOP=1 -U smartstock_publish -d smartstock_bi \
  -c "ALTER ROLE smartstock_publish PASSWORD '$SMARTSTOCK_BI_PASSWORD';" \
  -c "ALTER ROLE smartstock_reader PASSWORD '$SMARTSTOCK_BI_READER_PASSWORD';"
```

The Docker Compose `bi-credential-sync` one-shot service performs this synchronization before BI publication on fresh starts.

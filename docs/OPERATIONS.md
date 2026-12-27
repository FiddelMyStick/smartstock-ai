# Operations guide

Commands in this guide run on the Linux VM from the project checkout. The verified demo VM was allocated 12 vCPUs, about 21 GiB RAM and 150 GiB storage. These are the project host's allocations, not a guarantee of minimum requirements. Avoid running multiple heavy Spark jobs concurrently and leave disk space for Delta logs, checkpoints, Airflow logs and model artifacts.

## Start, inspect and stop

```bash
cd /home/archer/smartstock-ai
cp .env.example .env
chmod 600 .env
# Edit .env; keep the real credentials local and outside Git.
./scripts/stack-up.sh
./scripts/stack-status.sh
```

The scripts read `SMARTSTOCK_COMPOSE_PROJECT`, `SMARTSTOCK_CATALOG_PROJECT` and `SMARTSTOCK_CATALOG_OVERLAY` from `.env`. The normal checkout uses:

```dotenv
SMARTSTOCK_COMPOSE_PROJECT=smartstock-ai
SMARTSTOCK_CATALOG_PROJECT=smartstock-ai-catalog
SMARTSTOCK_CATALOG_OVERLAY=openmetadata.local.yml
```

For a second validation checkout on the same VM, use separate project names, a separate Docker network and a separate catalog port. The isolated overlay is optional:

```dotenv
SMARTSTOCK_COMPOSE_PROJECT=smartstock-validation
SMARTSTOCK_CATALOG_PROJECT=smartstock-validation-catalog
SMARTSTOCK_DOCKER_NETWORK=smartstock-validation_default
SMARTSTOCK_CATALOG_OVERLAY=openmetadata.isolated.yml
OPENMETADATA_PORT=18585
```

If `.env` is missing, `stack-up.sh`, `stack-status.sh` and `stack-down.sh` stop with a setup error instead of guessing which Docker project to control.

The start script runs the checked-out project under Compose projects `smartstock-ai` and `smartstock-ai-catalog`; it starts long-running services, including the CDC consumer, and starts the catalog when its pinned Compose file is present. Finite jobs such as the Airflow DAG, replay producer and one-shot dashboard/catalog provisioners are run separately; see [rebuild](REBUILD.md).

To inspect one service:

```bash
docker compose -p smartstock-ai logs --tail=150 dashboard
```

Replace `dashboard` with a Compose service name such as `airflow`, `spark-streaming`, `kafka-connect`, `superset` or `grafana`. OpenMetadata uses its separate Compose files:

```bash
docker compose -p smartstock-ai-catalog \
  -f data/openmetadata/upstream.yml \
  -f docker/openmetadata.local.yml logs --tail=150 openmetadata-server
```

Stop the project without deleting persistent state:

```bash
./scripts/stack-down.sh
```

This stops only the named SmartStock Compose projects and preserves named volumes and host data. Do not use `docker compose down -v`, `docker volume prune`, or a global Docker cleanup for routine shutdown.

## Configuration and source data

- Keep actual account credentials in the ignored `.env` file with mode `600`. See [account mapping](access.md); never commit or send the file.
- Keep the M5 source CSV files in `data/raw/m5/`. Batch ingestion needs `sales_train_validation.csv`, `calendar.csv`, and `sell_prices.csv`. The 30,490-series benchmark also uses `sales_train_evaluation.csv`; an optional benchmark archive can live in `data/experiments/input/m5.zip`.
- The pinned OpenMetadata Compose file belongs at `data/openmetadata/upstream.yml`. This file and the catalog's PostgreSQL bind-mount state are ignored runtime assets; the setup procedure verifies the upstream file's checksum.
- Spark uses `spark-submit --packages` to resolve Delta and Kafka connector JARs. A fresh run needs HTTPS access to Maven Central (`repo.maven.apache.org:443`) unless the required artifacts are already cached.
- `data/` is intentionally Git-ignored. It holds source data, generated Delta tables, checkpoints and local runtime state. Back up inputs and any state needed for reproducibility separately from Git.

## Browser access

The Compose overlays bind web interfaces to `127.0.0.1` on the VM. Use SSH port forwarding from your workstation rather than exposing the development services on the router. Replace `VM_SSH_HOST` with the VM's reachable LAN or Tailscale address:

```powershell
ssh -N `
  -L 8501:127.0.0.1:8501 `
  -L 8088:127.0.0.1:8088 `
  -L 8585:127.0.0.1:8585 `
  -L 5000:127.0.0.1:5000 `
  -L 8080:127.0.0.1:8080 `
  -L 3000:127.0.0.1:3000 `
  -L 9090:127.0.0.1:9090 `
  archer@VM_SSH_HOST
```

Then open:

| Local address | Service | Use |
|---|---|---|
| `http://localhost:8501/` | SmartStock dashboard | Business overview and simulated replenishment (`/inventory`) |
| `http://localhost:8088/superset/dashboard/smartstock-ai/` | Superset | Published business datasets and charts |
| `http://localhost:8080/` | Airflow | DAG runs, task state and task logs |
| `http://localhost:8585/` | OpenMetadata | Tables, schemas and lineage |
| `http://localhost:3000/` | Grafana | Service and pipeline monitoring |
| `http://localhost:9090/` | Prometheus | Metrics and alert state |
| `http://localhost:5000/` | MLflow | Forecast experiments and model artifacts |
| `http://localhost:8081/` | Spark master UI | Spark cluster status; forward this port separately if needed |
| `http://localhost:8083/connectors` | Kafka Connect | CDC connector API; forward this port separately if needed |

Account names and the matching `.env` keys are listed in [access.md](access.md). Never publish actual passwords or tokens in documentation.

## Pipeline map

```text
M5 CSV ─ Spark batch ─ Delta Bronze ─ validation/quarantine ─ Silver ─ Gold/features
PostgreSQL ─ Debezium ─ Kafka ─ Spark stream ─ Bronze ───────┘
Gold/features ─ Spark forecast + MLflow ─ forecast and simulated stock risk
Gold ─ PostgreSQL BI views ─ Superset dashboard
Airflow ─ finite orchestration, quality gate, stage receipts and business report
Prometheus/Blackbox ─ Grafana                     OpenMetadata ─ catalog/lineage
FastAPI ─ interactive overview and replenishment what-if export
```

For measured outcomes and boundaries, see [results](results.md). For data classification and retention, see [governance](governance.md).

## Compose orphan warning

The `catalog-register` one-shot service uses the root Compose file without the BI overlay. Docker may warn that `smartstock-ai-superset-1` and `smartstock-ai-bi-db-1` are orphans. This warning is expected because Superset and its database are defined in `docker/bi-compose.yml`; it does not indicate a failed registration. Do not add `--remove-orphans` to the catalog command, because that could stop the BI services.

# Isolated reproduction on the shared VM

This procedure uses GitHub as the code source. For a second instance on the same machine, choose a unique checkout, Compose project and catalog project. Check that the chosen host ports are available with `ss -ltn`. The existing catalog used port 8585 during the December 20 reproduction, so the new instance uses 18585. The other main ports were available.

```bash
mkdir /home/archer/smartstock-validation-20261220
cd /home/archer/smartstock-validation-20261220
git clone https://github.com/FiddelMyStick/smartstock-ai.git .
git pull --ff-only
git rev-parse HEAD
```

Follow [REBUILD](REBUILD.md#1-prepare-local-configuration-and-inputs) to configure a fresh owner-readable `.env` and prepare the CSV files. Set these non-secret parameters for this checkout and generate the passwords independently.

```dotenv
SMARTSTOCK_PROJECT_DIR=/home/archer/smartstock-validation-20261220
SMARTSTOCK_DOCKER_NETWORK=smartstock-validation_default
SMARTSTOCK_AIRFLOW_PUBLISH_BI=true
OPENMETADATA_PORT=18585
```

Set `SMARTSTOCK_CODE_REVISION` to the Git commit and `DOCKER_GID` to the Docker socket group. The archive provided by the team was extracted to `data/raw/m5/` and moved to `data/experiments/input/m5.zip`. The main stack was started using the existing locally cached dependency images specified by the GitHub checkout. Docker created new containers, volumes and a network.

```bash
main=(docker compose -p smartstock-validation -f docker-compose.yml -f docker/bi-compose.yml)
"${main[@]}" --profile '*' up -d postgres-source kafka kafka-connect spark-master spark-worker mlflow-server dashboard airflow prometheus grafana blackbox-exporter bi-db superset
"${main[@]}" --profile '*' run --rm -T spark-batch
"${main[@]}" --profile '*' up -d spark-streaming
"${main[@]}" --profile '*' run --rm -T -e REPLAY_EVENTS=20 -e REPLAY_DELAY_SECONDS=0 -e REPLAY_INJECT_INVALID=true spark-replay
```

Wait for the Bronze stream and checkpoint to be created. Record Delta count and checkpoint. Restart the consumer, replay the same keys again, and verify the count remains 21 before stopping streaming for the finite DAG.

```bash
"${main[@]}" restart spark-streaming
"${main[@]}" --profile '*' run --rm -T -e REPLAY_EVENTS=20 -e REPLAY_DELAY_SECONDS=0 -e REPLAY_INJECT_INVALID=true spark-replay
"${main[@]}" stop spark-streaming
"${main[@]}" exec -T airflow airflow dags trigger smartstock_finite_pipeline --run-id clean_reproduction_20261220 --conf '{"max_invalid_rows":1}'
```

The one invalid record is intentionally injected. Wait for success, then provision Superset using `"${main[@]}" run --rm -T bi-dashboard`. Save the successful manifest and report checksums. Run a strict test with a new run ID and `{"max_invalid_rows":0}`. Verify the rejection, two attempts, downstream task states, and unchanged reports. Launch a new run with threshold 1, then restart streaming after success.

## Isolated OpenMetadata

Download and checksum the pinned upstream definition as described in [REBUILD](REBUILD.md#2-provision-the-pinned-catalog-definition). The extra overlay `docker/openmetadata.isolated.yml` names the second catalog containers uniquely, sets a distinct subnet (172.16.242.0/24, verified unused at setup), and gives its PostgreSQL its own bind mount. Use a different subnet if needed.

```bash
docker compose -p smartstock-validation-catalog --project-directory "$PWD" \
  -f data/openmetadata/upstream.yml -f docker/openmetadata.local.yml \
  -f docker/openmetadata.isolated.yml up -d openmetadata-server
```

Once the service is ready, change the fresh OpenMetadata account password to the unique value in `.env`. Register the lakehouse explicitly on the isolated API port.

```bash
"${main[@]}" --profile catalog run --rm -T catalog-register \
  --api http://127.0.0.1:18585/api/v1 --lakehouse /opt/smartstock/data/lakehouse
```

## Evidence checks

```bash
docker run --rm --network none --memory 1600m \
  -v "$PWD/data:/opt/smartstock/data:ro" -v "$PWD/scripts:/opt/smartstock/scripts:ro" \
  --entrypoint python3 smartstock-spark:4.0.1-delta4.0.0 \
  /opt/smartstock/scripts/verify_clean_reproduction.py
python3 scripts/verify_sprint3.py livrables/preuves/clean-reproduction-20261220
python3 scripts/verify_m5_sprint2.py data/experiments/input/m5.zip livrables/preuves/sprint2
```

The browser checks use both `tests/smoke_inventory.cjs` and `tests/smoke_sprint5.cjs` with the tunneled dashboard URL. The dated evidence directory is separate from the earlier archived sprint proofs.

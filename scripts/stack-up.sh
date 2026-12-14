#!/usr/bin/env bash
set -Eeuo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
RUNTIME="${SMARTSTOCK_RUNTIME_DIR:-$ROOT}"
RUNTIME="$(cd -- "$RUNTIME" && pwd -P)"
PROJECT="${SMARTSTOCK_COMPOSE_PROJECT:-smartstock-ai}"
CATALOG_PROJECT="${SMARTSTOCK_CATALOG_PROJECT:-smartstock-ai-catalog}"

if [[ ! -f "$RUNTIME/.env" ]]; then
  printf 'Missing %s/.env. Copy .env.example to .env and set the required passwords first.\n' "$RUNTIME" >&2
  exit 2
fi

MAIN=(docker compose -p "$PROJECT" --project-directory "$RUNTIME" -f "$RUNTIME/docker-compose.yml" -f "$RUNTIME/docker/bi-compose.yml")
SERVICES=(postgres-source kafka kafka-connect spark-master spark-worker spark-streaming mlflow-server dashboard airflow prometheus grafana blackbox-exporter bi-db superset)

printf 'Starting SmartStock persistent services from %s (Compose project: %s)\n' "$RUNTIME" "$PROJECT"
"${MAIN[@]}" --profile '*' up -d "${SERVICES[@]}"

if [[ -f "$RUNTIME/data/openmetadata/upstream.yml" && -f "$RUNTIME/docker/openmetadata.local.yml" ]]; then
  printf 'Starting OpenMetadata catalog stack\n'
  docker compose -p "$CATALOG_PROJECT" \
    --project-directory "$RUNTIME" \
    -f "$RUNTIME/data/openmetadata/upstream.yml" \
    -f "$RUNTIME/docker/openmetadata.local.yml" \
    up -d openmetadata-server
else
  printf 'OpenMetadata not started: its pinned upstream Compose file is absent. See docs/OPERATIONS.md.\n'
fi

printf '\nSmartStock services requested. Check status with scripts/stack-status.sh.\n'

#!/usr/bin/env bash
set -Eeuo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
RUNTIME="${SMARTSTOCK_RUNTIME_DIR:-$ROOT}"
RUNTIME="$(cd -- "$RUNTIME" && pwd -P)"

if [[ ! -f "$RUNTIME/.env" ]]; then
  printf 'Missing %s/.env. Run "cp .env.example .env", set unique passwords/project names, then run chmod 600 .env.\n' "$RUNTIME" >&2
  exit 2
fi

COMPOSE_PROJECT_OVERRIDE="${SMARTSTOCK_COMPOSE_PROJECT:-}"
CATALOG_PROJECT_OVERRIDE="${SMARTSTOCK_CATALOG_PROJECT:-}"
set -a
source "$RUNTIME/.env"
set +a

PROJECT="${COMPOSE_PROJECT_OVERRIDE:-${SMARTSTOCK_COMPOSE_PROJECT:-smartstock-ai}}"
CATALOG_PROJECT="${CATALOG_PROJECT_OVERRIDE:-${SMARTSTOCK_CATALOG_PROJECT:-smartstock-ai-catalog}}"

MAIN=(docker compose -p "$PROJECT" --project-directory "$RUNTIME" -f "$RUNTIME/docker-compose.yml" -f "$RUNTIME/docker/bi-compose.yml")
SERVICES=(postgres-source source-credential-sync kafka kafka-connect spark-master spark-worker spark-streaming mlflow-server dashboard airflow prometheus grafana blackbox-exporter bi-db bi-credential-sync superset)

printf 'Starting SmartStock persistent services from %s (Compose project: %s)\n' "$RUNTIME" "$PROJECT"
"${MAIN[@]}" --profile '*' up -d "${SERVICES[@]}"
printf 'Reconnecting MLflow, Dashboard and Superset to the selected Compose network\n'
"${MAIN[@]}" --profile '*' up -d --force-recreate mlflow-server dashboard superset

CATALOG_OVERLAY=""
if [[ -n "${SMARTSTOCK_CATALOG_OVERLAY:-}" && -f "$RUNTIME/docker/$SMARTSTOCK_CATALOG_OVERLAY" ]]; then
  CATALOG_OVERLAY="$RUNTIME/docker/$SMARTSTOCK_CATALOG_OVERLAY"
elif [[ -f "$RUNTIME/docker/openmetadata.local.yml" ]]; then
  CATALOG_OVERLAY="$RUNTIME/docker/openmetadata.local.yml"
elif [[ -f "$RUNTIME/docker/openmetadata.isolated.yml" ]]; then
  CATALOG_OVERLAY="$RUNTIME/docker/openmetadata.isolated.yml"
fi

if [[ -f "$RUNTIME/data/openmetadata/upstream.yml" && -n "$CATALOG_OVERLAY" ]]; then
  printf 'Starting OpenMetadata catalog stack\n'
  docker compose -p "$CATALOG_PROJECT" \
    --project-directory "$RUNTIME" \
    -f "$RUNTIME/data/openmetadata/upstream.yml" \
    -f "$CATALOG_OVERLAY" \
    up -d openmetadata-server
else
  printf 'OpenMetadata not started: its pinned upstream Compose file is absent. See docs/OPERATIONS.md.\n'
fi

printf '\nSmartStock services requested. Check status with scripts/stack-status.sh.\n'

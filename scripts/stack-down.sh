#!/usr/bin/env bash
set -Eeuo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
RUNTIME="${SMARTSTOCK_RUNTIME_DIR:-$ROOT}"
RUNTIME="$(cd -- "$RUNTIME" && pwd -P)"

if [[ ! -f "$RUNTIME/.env" ]]; then
  printf 'Missing %s/.env; refusing to guess which Compose project to stop. Run "cp .env.example .env", set project names/passwords, then run chmod 600 .env.\n' "$RUNTIME" >&2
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

printf 'Stopping all services in the SmartStock Compose project %s. Volumes and data are preserved.\n' "$PROJECT"
"${MAIN[@]}" --profile '*' stop

CATALOG_OVERLAY=""
if [[ -n "${SMARTSTOCK_CATALOG_OVERLAY:-}" && -f "$RUNTIME/docker/$SMARTSTOCK_CATALOG_OVERLAY" ]]; then
  CATALOG_OVERLAY="$RUNTIME/docker/$SMARTSTOCK_CATALOG_OVERLAY"
elif [[ -f "$RUNTIME/docker/openmetadata.local.yml" ]]; then
  CATALOG_OVERLAY="$RUNTIME/docker/openmetadata.local.yml"
elif [[ -f "$RUNTIME/docker/openmetadata.isolated.yml" ]]; then
  CATALOG_OVERLAY="$RUNTIME/docker/openmetadata.isolated.yml"
fi

if [[ -f "$RUNTIME/data/openmetadata/upstream.yml" && -n "$CATALOG_OVERLAY" ]]; then
  docker compose -p "$CATALOG_PROJECT" \
    --project-directory "$RUNTIME" \
    -f "$RUNTIME/data/openmetadata/upstream.yml" \
    -f "$CATALOG_OVERLAY" \
    stop
fi

printf '\nSmartStock project services stopped. Docker itself and unrelated containers are untouched.\n'

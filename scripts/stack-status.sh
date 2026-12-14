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
"${MAIN[@]}" --profile '*' ps

if [[ -f "$RUNTIME/data/openmetadata/upstream.yml" && -f "$RUNTIME/docker/openmetadata.local.yml" ]]; then
  docker compose -p "$CATALOG_PROJECT" \
    --project-directory "$RUNTIME" \
    -f "$RUNTIME/data/openmetadata/upstream.yml" \
    -f "$RUNTIME/docker/openmetadata.local.yml" \
    ps
fi

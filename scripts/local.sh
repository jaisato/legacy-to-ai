#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
unset ANALYTICS_ADMIN_TOKEN INDEX_ADMIN_TOKEN INDEX_MIGRATION_PASSWORD INDEX_DATABASE_PASSWORD INDEX_SERVICE_TOKEN QDRANT_API_KEY SEARCH_IMAGE SEARCH_BASE_URL SOURCE_BASE_URL KAFKA_BOOTSTRAP_SERVERS OLLAMA_BASE_URL QDRANT_BASE_URL EMBEDDING_MODEL CDC_PASSWORD DATABASE_PASSWORD MIGRATION_PASSWORD APP_DATABASE_PASSWORD APP_IMAGE LOCAL_PORT COMPOSE_PROJECT_NAME SESSION_COOKIE_SECURE
compose=(docker compose --project-name legacy-to-ai --env-file .env.local -f compose.yaml -f compose.local.yaml -f compose.search.yaml)
case "${LOCAL_ACCELERATOR:-cpu}" in
  cpu) ;;
  gpu) compose+=(-f compose.gpu.yaml) ;;
  *) echo "LOCAL_ACCELERATOR must be cpu or gpu" >&2; exit 2 ;;
esac
exec "${compose[@]}" "$@"

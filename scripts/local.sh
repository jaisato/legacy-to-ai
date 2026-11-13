#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
unset DATABASE_PASSWORD APP_IMAGE LOCAL_PORT COMPOSE_PROJECT_NAME
exec docker compose --project-name legacy-to-ai --env-file .env.local -f compose.yaml -f compose.local.yaml "$@"

#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
unset CDC_PASSWORD DATABASE_PASSWORD MIGRATION_PASSWORD APP_DATABASE_PASSWORD APP_IMAGE LOCAL_PORT COMPOSE_PROJECT_NAME SESSION_COOKIE_SECURE
exec docker compose --project-name legacy-to-ai --env-file .env.local -f compose.yaml -f compose.local.yaml "$@"

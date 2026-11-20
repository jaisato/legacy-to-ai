#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
umask 077
mkdir -p .local
exec 9>.local/bootstrap.lock
flock 9
[[ ! -L .env.local ]] || { echo 'Refusing a symlink for local secrets.' >&2; exit 1; }
if [[ ! -e .env.local ]]; then
  (set -o noclobber; printf 'LOCAL_PORT=18081\n' > .env.local)
fi
chmod 600 .env.local
for key in TELEMETRY_SCRAPE_TOKEN DATABASE_PASSWORD MIGRATION_PASSWORD APP_DATABASE_PASSWORD CDC_PASSWORD INDEX_MIGRATION_PASSWORD INDEX_DATABASE_PASSWORD INDEX_SERVICE_TOKEN INDEX_ADMIN_TOKEN QDRANT_API_KEY ANALYTICS_ADMIN_TOKEN SUPPORT_TICKETS_SERVICE_TOKEN ANALYTICS_MIGRATION_PASSWORD ANALYTICS_INGEST_PASSWORD ANALYTICS_PUBLISHER_PASSWORD ANALYTICS_READER_PASSWORD POLARIS_DATABASE_PASSWORD DAGSTER_DATABASE_PASSWORD POLARIS_ROOT_SECRET POLARIS_PUBLISHER_SECRET POLARIS_READER_SECRET S3_PUBLISHER_SECRET S3_READER_SECRET S3_CATALOG_SECRET; do
  if ! grep -q "^${key}=" .env.local; then
    password=$(od -An -N32 -tx1 /dev/urandom | tr -d ' \n')
    printf '%s=%s\n' "$key" "$password" >> .env.local
  fi
done

for key in LOCAL_UID LOCAL_GID; do
  if ! grep -q "^${key}=" .env.local; then
    if [[ "$key" == LOCAL_UID ]]; then value=$(id -u); else value=$(id -g); fi
    printf '%s=%s\n' "$key" "$value" >> .env.local
  fi
done
python3 scripts/analytics-secrets.py
mkdir -p .local/observability
if [[ ! -e .local/observability/grafana-password ]]; then
  od -An -N32 -tx1 /dev/urandom | tr -d ' \n' > .local/observability/grafana-password
fi
sed -n 's/^TELEMETRY_SCRAPE_TOKEN=//p' .env.local > .local/observability/scrape-token

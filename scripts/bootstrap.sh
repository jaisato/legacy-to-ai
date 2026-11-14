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
for key in DATABASE_PASSWORD MIGRATION_PASSWORD APP_DATABASE_PASSWORD CDC_PASSWORD INDEX_MIGRATION_PASSWORD INDEX_DATABASE_PASSWORD INDEX_SERVICE_TOKEN INDEX_ADMIN_TOKEN QDRANT_API_KEY ANALYTICS_ADMIN_TOKEN ANALYTICS_MIGRATION_PASSWORD ANALYTICS_INGEST_PASSWORD ANALYTICS_PUBLISHER_PASSWORD ANALYTICS_READER_PASSWORD; do
  if ! grep -q "^${key}=" .env.local; then
    password=$(od -An -N32 -tx1 /dev/urandom | tr -d ' \n')
    printf '%s=%s\n' "$key" "$password" >> .env.local
  fi
done

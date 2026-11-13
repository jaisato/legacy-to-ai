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
for key in DATABASE_PASSWORD MIGRATION_PASSWORD APP_DATABASE_PASSWORD CDC_PASSWORD; do
  if ! grep -q "^${key}=" .env.local; then
    password=$(od -An -N32 -tx1 /dev/urandom | tr -d ' \n')
    printf '%s=%s\n' "$key" "$password" >> .env.local
  fi
done

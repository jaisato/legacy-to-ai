#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
umask 077
if [[ ! -e .env.local ]]; then
  password=$(od -An -N32 -tx1 /dev/urandom | tr -d ' \n')
  (set -o noclobber; printf 'DATABASE_PASSWORD=%s\nLOCAL_PORT=18081\n' "$password" > .env.local)
fi

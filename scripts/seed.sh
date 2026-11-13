#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p .local/credentials
chmod 700 .local/credentials
bash scripts/local.sh run --rm --no-deps -T --user "$(id -u):$(id -g)" \
  -e SPRING_PROFILES_ACTIVE=seed -v "$PWD/.local/credentials:/credentials" app "$@"

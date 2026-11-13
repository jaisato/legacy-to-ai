#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
compose=(bash scripts/local.sh)
"${compose[@]}" exec -T app curl --fail --silent http://localhost:8080/actuator/health/readiness
"${compose[@]}" exec -T app curl --fail --silent http://localhost:8080/ | grep -q 'Legacy to AI'
printf '\nFoundation UI and PostgreSQL readiness passed.\n'
bash scripts/seed.sh --renew-tokens
docker run --rm --network legacy-to-ai_default --user "$(id -u):$(id -g)" \
 -v "$PWD/.local/credentials:/credentials:ro" -v "$PWD/scripts/smoke-domain.py:/check.py:ro" \
 python:3.12-slim-bookworm@sha256:935c3c5b12357a7e10caa9c1e6ca5692344d97cf229832ef584be2cec9fc03df python /check.py

"${compose[@]}" run --rm --no-deps connector-init check

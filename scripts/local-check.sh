#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
compose=(bash scripts/local.sh)
"${compose[@]}" exec -T app curl --fail --silent http://localhost:8080/actuator/health/readiness
"${compose[@]}" exec -T app curl --fail --silent http://localhost:8080/ | grep -q 'Legacy to AI'
printf '\nFoundation UI and PostgreSQL readiness passed.\n'

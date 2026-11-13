#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ $# -eq 0 ]]; then set -- clean verify; fi
exec bash scripts/test.sh -f services/search/pom.xml "$@"

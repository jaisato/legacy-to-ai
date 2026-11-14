#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
umask 077
mkdir -p .local/go-mod .local/go-build .local/phase5-evidence/ingest
run_id="$(date -u +%Y%m%dt%H%M%S)-$(od -An -N4 -tx1 /dev/urandom | tr -d ' \n')"
evidence="$PWD/.local/phase5-evidence/ingest/$run_id"
mkdir -p "$evidence"
export TEST_PASSWORD="$(od -An -N32 -tx1 /dev/urandom | tr -d ' \n')"
export TEST_UID="$(id -u)" TEST_GID="$(id -g)"
compose=(docker compose -p "analytics-test-$run_id" -f docker/analytics/test.compose.yaml)
cleanup() {
  "${compose[@]}" logs --no-color > "$evidence/services.log" 2>&1 || true
  "${compose[@]}" down --volumes --remove-orphans > "$evidence/cleanup.log" 2>&1 || true
}
trap cleanup EXIT
"${compose[@]}" run --rm tests 2>&1 | tee "$evidence/tests.log"

cp .local/analytics-coverage.out "$evidence/coverage.out"
"${compose[@]}" run --rm --no-deps --entrypoint go tests tool cover -func=/work/.local/analytics-coverage.out > "$evidence/coverage.txt"
python3 - "$evidence/coverage.txt" <<'PYTHON'
import pathlib,sys
lines=pathlib.Path(sys.argv[1]).read_text().splitlines()
line=next(line for line in lines if line.startswith('total:'))
percent=float(line.split()[-1].rstrip('%'))
print(f'Go statement coverage: {percent}% (required: 85%)')
if percent < 85: raise SystemExit(1)
PYTHON

#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
umask 077
run_id="$(date -u +%Y%m%dt%H%M%S)-$(od -An -N4 -tx1 /dev/urandom | tr -d ' \n')"
evidence="$PWD/.local/phase5-evidence/lake/$run_id"
mkdir -p "$evidence/credentials"
python3 - "$evidence" "$run_id" <<'PY'
from pathlib import Path
import os,re,secrets,sys,uuid
folder=Path(sys.argv[1]);run=sys.argv[2]
keys=set()
for name in ('compose.yaml','compose.analytics.yaml','docker/analytics/lake.test.yaml'):
 keys.update(re.findall(r'\$\{([A-Z_]+):\?',Path(name).read_text()))
keys.update(['POLARIS_ROOT_SECRET','POLARIS_PUBLISHER_SECRET','POLARIS_READER_SECRET','S3_PUBLISHER_SECRET','S3_READER_SECRET','S3_CATALOG_SECRET'])
values={key:secrets.token_hex(32) for key in keys}
values.update(LOCAL_UID=str(os.getuid()),LOCAL_GID=str(os.getgid()),
 ANALYTICS_SECRETS_DIR=str(folder/'credentials'),
 ANALYTICS_PUBLISHER_IMAGE='legacy-analytics-publisher-test:'+run,
 ANALYTICS_INGEST_IMAGE='legacy-analytics-ingest-test:'+run)
(folder/'environment').write_text(''.join(key+'='+value+'\n' for key,value in values.items()))
(folder/'event-id').write_text(str(uuid.uuid4()))
PY
python3 scripts/analytics-secrets.py --env-file "$evidence/environment" --directory "$evidence/credentials"
compose=(docker compose -p "lake-test-$run_id" --env-file "$evidence/environment" -f compose.yaml -f compose.analytics.yaml -f docker/analytics/lake.test.yaml)
cleanup() {
  "${compose[@]}" logs --no-color > "$evidence/services.log" 2>&1 || true
  "${compose[@]}" exec -T db psql -U legacy -d legacy_analytics -At -c 'SELECT id,state,item_count,snapshot_id FROM analytics.batches ORDER BY created_at' > "$evidence/batches.log" 2>&1 || true
  "${compose[@]}" --profile analytics --profile test down --volumes --remove-orphans > "$evidence/cleanup.log" 2>&1 || true
}
trap cleanup EXIT
"${compose[@]}" build analytics-publish analytics-migrate > "$evidence/build.log" 2>&1
"${compose[@]}" --profile analytics up --wait --wait-timeout 300 polaris s3 > "$evidence/infrastructure.log" 2>&1
"${compose[@]}" run --rm --no-deps analytics-migrate > "$evidence/migration.log" 2>&1
"${compose[@]}" run --rm --no-deps catalog-init > "$evidence/catalog.log" 2>&1
"${compose[@]}" run --rm --no-deps table-init > "$evidence/table.log" 2>&1
"${compose[@]}" run --rm --no-deps lake-tests 2>&1 | tee "$evidence/tests.log"
smoke_id=$(cat "$evidence/event-id")
"${compose[@]}" run --rm --no-deps lake-tests dagster_smoke.py prepare "$smoke_id" > "$evidence/smoke-prepare.log" 2>&1
"${compose[@]}" --profile analytics up --wait --wait-timeout 300 analytics-daemon analytics-web > "$evidence/dagster.log" 2>&1
"${compose[@]}" run --rm --no-deps lake-tests dagster_smoke.py verify "$smoke_id" > "$evidence/smoke-before.json" 2> "$evidence/smoke-before.log"
"${compose[@]}" restart db seaweed-core s3 polaris analytics-code analytics-daemon analytics-web > "$evidence/restart.log" 2>&1
"${compose[@]}" --profile analytics up --wait --wait-timeout 300 analytics-daemon analytics-web > "$evidence/restart-ready.log" 2>&1
"${compose[@]}" run --rm --no-deps lake-tests dagster_smoke.py verify "$smoke_id" > "$evidence/smoke-after.json" 2> "$evidence/smoke-after.log"
python3 - "$evidence" <<'PY'
import json,pathlib,sys
p=pathlib.Path(sys.argv[1]);before=json.loads((p/'smoke-before.json').read_text());after=json.loads((p/'smoke-after.json').read_text())
for field in ('event_id','count','table_uuid','snapshot_id'):
 if before[field]!=after[field]:raise SystemExit('Persistent publication changed after restart: '+field)
print('Dagster publication and independent Iceberg read survived PostgreSQL/catalog/S3/worker restart')
PY

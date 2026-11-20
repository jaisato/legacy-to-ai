#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
: "${EVAL_PROJECT:?Choose a new legacy-to-ai-eval-* Compose project}"
[[ "$EVAL_PROJECT" =~ ^legacy-to-ai-eval-[a-z0-9-]{1,40}$ ]] || {
  echo 'Use an isolated legacy-to-ai-eval-* project.' >&2
  exit 2
}
bash scripts/bootstrap.sh
export APP_IMAGE="legacy-to-ai:${EVAL_PROJECT}"
compose=(docker compose --project-name "$EVAL_PROJECT" --env-file .env.local -f compose.yaml)
"${compose[@]}" up --build --wait --wait-timeout 180 migrate
"${compose[@]}" wait migrate
"${compose[@]}" exec -T db psql -X -U legacy -d legacy --file=- < evaluation/dataset.sql

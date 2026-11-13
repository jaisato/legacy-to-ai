#!/usr/bin/env bash
set -euo pipefail
# The config contains an env-provider reference, never the database password.
mode=${1:-register}
[[ $mode == register || $mode == check ]] || exit 2
base_url=${CDC_CONNECT_URL:-http://connect:8083}
config=${CDC_CONNECTOR_CONFIG:-/connector.json}
ready_timeout=${CDC_READY_TIMEOUT_SECONDS:-120}
[[ $ready_timeout =~ ^[0-9]+$ ]] && (( ready_timeout >= 1 && ready_timeout <= 120 )) || exit 2
if [[ $mode == register ]]; then
 curl --connect-timeout 5 --max-time 15 --fail --silent --show-error -X PUT -H 'Content-Type: application/json' --data-binary "@$config" "$base_url/connectors/legacy-outbox/config" >/dev/null
fi
deadline=$((SECONDS + ready_timeout))
while (( SECONDS < deadline )); do
 remaining=$((deadline - SECONDS))
 request_timeout=$((remaining < 15 ? remaining : 15))
 if response=$(curl --connect-timeout 5 --max-time "$request_timeout" --silent --write-out $'\n%{http_code}' "$base_url/connectors/legacy-outbox/status"); then
   code=${response##*$'\n'}
   status=${response%$'\n'*}
   case "$code" in
     200)
       if printf '%s' "$status" | grep -q '"connector":{"state":"RUNNING"' &&
          printf '%s' "$status" | grep -q '"tasks":\[{"id":0,"state":"RUNNING"'; then
         echo 'CDC connector and task are running.'; exit 0
       fi
       ;;
     404|503) ;; # Registration can precede REST status visibility during startup.
     *) echo "CDC status request failed (HTTP $code)." >&2; exit 1 ;;
   esac
 else
   # A transport outage during registration is retryable within the same deadline.
   code=transport
 fi
 if [[ $mode == check ]]; then
   echo 'CDC connector is not ready; inspect private Connect logs.' >&2; exit 1
 fi
 remaining=$((deadline - SECONDS))
 (( remaining > 0 )) || break
 sleep "$((remaining < 2 ? remaining : 2))"
done
echo 'CDC connector did not become ready.' >&2
exit 1

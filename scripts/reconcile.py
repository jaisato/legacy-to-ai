#!/usr/bin/env python3
"""Start/resume a durable reconciliation; print metadata only, never credentials."""
import argparse
import json
import os
import time
import urllib.error
import urllib.request


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-id", help="Inspect/resume waiting for an existing run")
    parser.add_argument("--wait-seconds", type=int, default=600)
    args = parser.parse_args()
    token = os.environ.get("INDEX_ADMIN_TOKEN", "")
    if len(token) < 32:
        raise SystemExit("A dedicated INDEX_ADMIN_TOKEN is required")
    base = os.environ.get("RECONCILE_URL", "http://search:8081") + "/internal/v1/admin/reconcile"

    def call(path, method="GET"):
        request = urllib.request.Request(base + path, method=method,
                                        headers={"Authorization": "Bearer " + token})
        try:
            with urllib.request.urlopen(request, timeout=10) as response:
                return json.load(response)
        except urllib.error.HTTPError as error:
            raise SystemExit("Maintenance API returned HTTP " + str(error.code)) from None
        except urllib.error.URLError:
            raise SystemExit("Maintenance API unavailable; durable run can be resumed") from None

    run = args.run_id or call("", "POST")["run_id"]
    print(json.dumps({"run_id": run}), flush=True)
    deadline = time.monotonic() + max(0, args.wait_seconds)
    while True:
        status = call("/" + run)
        if status["phase"] in ("complete", "expired", "capacity_exceeded") or time.monotonic() >= deadline:
            print(json.dumps(status), flush=True)
            return 0 if status["phase"] == "complete" else 1
        time.sleep(2)


if __name__ == "__main__":
    raise SystemExit(main())

#!/usr/bin/env python3
"""Explicit durable source backfill / quarantine recovery. Never accepts event payloads."""
import argparse
import json
import os
import time
import urllib.error
import urllib.request
import uuid


def main():
    p = argparse.ArgumentParser()
    p.add_argument("kind", choices=["backfill", "projection", "notification", "status"])
    p.add_argument("--request-id", help="Reuse this UUID to retry admission safely")
    p.add_argument("--tenant")
    p.add_argument("--type", choices=["customer", "product", "order"])
    p.add_argument("--aggregate")
    p.add_argument("--receipt", help="Existing quarantined inbox receipt UUID")
    p.add_argument("--wait-seconds", type=int, default=600)
    a = p.parse_args()
    if a.kind == "status" and not a.request_id:
        p.error("status requires --request-id")
    request_id = str(uuid.UUID(a.request_id)) if a.request_id else str(uuid.uuid4())
    token = os.environ.get("INDEX_ADMIN_TOKEN", "")
    if len(token) < 32:
        raise SystemExit("A dedicated INDEX_ADMIN_TOKEN is required")
    url = os.environ.get("RECONCILE_URL", "http://search:8081") + "/internal/v1/admin/recovery/" + request_id

    def call(method, body=None):
        request = urllib.request.Request(url, method=method,
            headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"},
            data=json.dumps(body).encode() if body else None)
        try:
            with urllib.request.urlopen(request, timeout=15) as response:
                return json.load(response)
        except urllib.error.HTTPError as error:
            raise SystemExit("Recovery API returned HTTP " + str(error.code)) from None
        except urllib.error.URLError:
            raise SystemExit("Recovery API unavailable; retry with the printed request UUID") from None

    # Print identity before the network request, including ambiguous admission failures.
    print(json.dumps({"request_id": request_id}), flush=True)
    if a.kind != "status":
        call("PUT", {"kind": a.kind, "tenant": a.tenant, "type": a.type,
                     "aggregate": a.aggregate, "receipt": a.receipt})
    deadline = time.monotonic() + max(0, a.wait_seconds)
    while True:
        job = call("GET")
        if job["status"] in ("complete", "failed") or time.monotonic() >= deadline:
            print(json.dumps(job), flush=True)
            return 0 if job["status"] == "complete" else 1
        time.sleep(1)


if __name__ == "__main__":
    raise SystemExit(main())

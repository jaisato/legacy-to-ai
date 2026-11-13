#!/usr/bin/env python3
"""Explicit generation lifecycle operations, authenticated with the dedicated admin credential."""
import argparse
import json
import os
import time
import urllib.error
import urllib.request
import uuid


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("kind", choices=["rebuild", "generation-status", "activate", "rollback", "abort", "prune", "recover"])
    parser.add_argument("--request-id")
    parser.add_argument("--target")
    parser.add_argument("--template", choices=["v2"])
    parser.add_argument("--wait-seconds", type=int, default=600)
    args = parser.parse_args()
    token = os.environ.get("INDEX_ADMIN_TOKEN", "")
    if len(token) < 32:
        raise SystemExit("A dedicated INDEX_ADMIN_TOKEN is required")
    base = os.environ.get("RECONCILE_URL", "http://search:8081") + "/internal/v1/admin/generations"

    def call(method, suffix="", body=None):
        request = urllib.request.Request(base + suffix, method=method,
            headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"},
            data=json.dumps(body).encode() if body is not None else None)
        try:
            with urllib.request.urlopen(request, timeout=15) as response:
                return json.load(response)
        except urllib.error.HTTPError as error:
            raise SystemExit("Generation API returned HTTP " + str(error.code)) from None
        except (urllib.error.URLError, TimeoutError):
            raise SystemExit("Generation API unavailable; repeat with the printed request UUID") from None

    if args.kind == "generation-status":
        suffix = "/" + str(uuid.UUID(args.request_id)) if args.request_id else ""
        print(json.dumps(call("GET", suffix)), flush=True)
        return 0
    if args.kind == "rebuild":
        if args.target or args.template != "v2":
            parser.error("rebuild requires --template v2 and no --target")
    elif not args.target or args.template:
        parser.error("this operation requires --target UUID and no --template")
    request_id = str(uuid.UUID(args.request_id)) if args.request_id else str(uuid.uuid4())
    target = str(uuid.UUID(args.target)) if args.target else None
    print(json.dumps({"request_id": request_id}), flush=True)
    suffix = "/" + request_id
    call("POST", suffix, {"kind": args.kind, "target": target, "template": args.template})
    deadline = time.monotonic() + max(0, args.wait_seconds)
    while True:
        result = call("GET", suffix)
        if result["phase"] in ("complete", "failed") or time.monotonic() >= deadline:
            print(json.dumps(result), flush=True)
            return 0 if result["phase"] == "complete" else 1
        time.sleep(1)


if __name__ == "__main__":
    raise SystemExit(main())

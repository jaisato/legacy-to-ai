#!/usr/bin/env python3
"""Explicit generation lifecycle operations, authenticated with the dedicated admin credential."""
import argparse
import json
import http.client
import os
import time
import urllib.error
import urllib.request
import uuid


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("kind", choices=["upgrade-v3", "rebuild", "generation-status", "activate", "rollback", "abort", "prune", "recover"])
    parser.add_argument("--request-id")
    parser.add_argument("--target")
    parser.add_argument("--template", choices=["v2", "v3"])
    parser.add_argument("--wait-seconds", type=int, default=600)
    args = parser.parse_args()
    deadline = time.monotonic() + max(0, args.wait_seconds)
    token = os.environ.get("INDEX_ADMIN_TOKEN", "")
    if len(token) < 32:
        raise SystemExit("A dedicated INDEX_ADMIN_TOKEN is required")
    base = os.environ.get("RECONCILE_URL", "http://search:8081") + "/internal/v1/admin/generations"

    class AdmissionUnavailable(Exception):
        pass

    def call(method, suffix="", body=None, admission=False):
        remaining = deadline - time.monotonic()
        if args.wait_seconds > 0 and remaining <= 0:
            raise SystemExit("Generation CLI deadline exhausted; inspect/resume the printed request UUID")
        timeout = min(15, remaining) if args.wait_seconds > 0 else 15

        request = urllib.request.Request(base + suffix, method=method,
            headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"},
            data=json.dumps(body).encode() if body is not None else None)
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                return json.load(response)
        except urllib.error.HTTPError as error:
            if admission and error.code == 503:
                error.close()
                raise AdmissionUnavailable("HTTP 503") from None
            detail = error.read(4096).decode("utf-8", errors="replace")
            raise SystemExit("Generation API returned HTTP " + str(error.code) + ": " + detail) from None
        except (urllib.error.URLError, TimeoutError, ConnectionError, http.client.HTTPException) as error:
            if admission:
                raise AdmissionUnavailable("transport uncertainty: " + type(error).__name__) from None
            raise SystemExit("Generation API unavailable; repeat with the printed request UUID") from None

    if args.kind == "generation-status":
        suffix = "/" + str(uuid.UUID(args.request_id)) if args.request_id else ""
        print(json.dumps(call("GET", suffix)), flush=True)
        return 0
    def operation(kind, target=None, template=None, request_id=None):
        request_id = request_id or str(uuid.uuid4())
        print(json.dumps({"request_id": request_id, "kind": kind, "target": target}), flush=True)
        suffix = "/" + request_id
        body = {"kind": kind, "target": target, "template": template}
        retry = 0
        while True:
            try:
                call("POST", suffix, body, admission=True)
                break
            except AdmissionUnavailable as error:
                remaining = deadline - time.monotonic()
                print(json.dumps({"request_id": request_id, "kind": kind,
                    "admission": "uncertain_or_busy", "retry": retry, "detail": str(error)}), flush=True)
                if remaining <= 0 or args.wait_seconds == 0:
                    raise SystemExit("Generation admission deadline exhausted; resume the same printed request UUID") from None
                retry += 1
                time.sleep(min(1, remaining))
        while True:
            result = call("GET", suffix)
            if result["phase"] in ("complete", "failed") or time.monotonic() >= deadline:
                print(json.dumps(result), flush=True)
                if result["phase"] != "complete":
                    raise SystemExit("Generation operation is " + result["phase"] +
                                     "; inspect last_error/work, then resume the printed request UUID")
                return result
            time.sleep(min(1, max(0, deadline - time.monotonic())))

    def installed(status, target, already=False):
        active = next(g for g in status["generations"] if g["id"] == target)
        if status["control"]["active_id"] != target or status["control"]["gated"] or active.get("recovery_required"):
            raise SystemExit("v3 activation/recovery has not converged; inspect generation-status")
        work = [w for w in status["work"] if w["generation_id"] == target]
        if any(w["status"] == "quarantined" for w in work):
            raise SystemExit("Active v3 has quarantined work: " + json.dumps(work))
        pending = [w for w in work if w["status"] != "applied"]
        result = "already_active" if already else "active"
        print(json.dumps({"status": result + ("_with_pending" if pending else ""),
            "active_id": target, "active": active, "pending_work": pending,
            "rollback_limitations": [w for w in status["work"] if w["generation_id"] != target and w["status"] == "quarantined"],
            "work": status["work"]}), flush=True)
        return 0

    if args.kind == "upgrade-v3":
        if args.target or args.template:
            parser.error("upgrade-v3 selects the installation's v3 candidate; no target/template")
        status = call("GET")
        active = next(g for g in status["generations"] if g["id"] == status["control"]["active_id"])
        if active["template_revision"] == "v3":
            return installed(status, active["id"], already=True)
        candidates = [g for g in status["generations"] if g["template_revision"] == "v3"
                      and g["lifecycle"] not in ("pruned", "aborted", "pruning")]
        if len(candidates) > 1:
            raise SystemExit("Ambiguous v3 candidates; use explicit generation lifecycle commands")
        if candidates:
            target = candidates[0]["id"]
            if candidates[0]["lifecycle"] == "retired":
                # Reactivation requires a fresh physical validation, not replay of a completed switch.
                operation("rollback", target=target, request_id=str(uuid.uuid5(uuid.UUID(target),
                    "upgrade-v3-rollback-" + str(status["control"]["revision"]))))
                return installed(call("GET"), target)
            rebuilds = [o for o in status["operations"] if o["target_id"] == target and o["kind"] == "rebuild"]
            if not rebuilds:
                raise SystemExit("Candidate rebuild not in recent operation window; resume explicitly")
            operation("rebuild", template="v3", request_id=rebuilds[0]["id"])
        else:
            if sum(g["lifecycle"] != "pruned" for g in status["generations"]) >= 2:
                raise SystemExit("Generation capacity full: explicitly prune a selected retired/aborted generation; rollback state is never removed automatically")
            # Stable admission key for this active descriptor; retries cannot allocate another candidate.
            request_id = args.request_id or str(uuid.uuid5(uuid.UUID(active["id"]), "upgrade-v3-rebuild-" + str(status["control"]["revision"]) + "-" + str(len(status["generations"]))))
            target = operation("rebuild", template="v3", request_id=request_id)["target_id"]
        status = call("GET")
        bad = [w for w in status["work"] if w["generation_id"] == target and w["status"] == "quarantined"]
        if bad:
            raise SystemExit("v3 has quarantined work: " + json.dumps(bad))
        operation("activate", target=target,
                  request_id=str(uuid.uuid5(uuid.UUID(target), "upgrade-v3-activate")))
        return installed(call("GET"), target)
    if args.kind == "rebuild":
        if args.target:
            parser.error("rebuild requires no --target")
        args.template = args.template or "v3"
    elif not args.target or args.template:
        parser.error("this operation requires --target UUID and no --template")
    operation(args.kind, str(uuid.UUID(args.target)) if args.target else None,
              args.template, str(uuid.UUID(args.request_id)) if args.request_id else None)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

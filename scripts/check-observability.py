#!/usr/bin/env python3
"""Exercise an actual outbox write and wait for its trace on the local stack."""
import json
import os
from pathlib import Path
import secrets
import subprocess
import time
from urllib.error import HTTPError
from urllib.request import HTTPRedirectHandler, Request, build_opener
import uuid

ROOT = Path(__file__).resolve().parents[1]
os.chdir(ROOT)
TOKEN = json.loads(Path(".local/credentials/demo.json").read_text())["accounts"]["a.admin"]["token"]
BASE = "http://127.0.0.1:18081"
TRACE = secrets.token_hex(16)


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


opener = build_opener(NoRedirect)


def api(path, method="GET", body=None, trace=None):
    headers = {"Authorization": "Bearer " + TOKEN, "Content-Type": "application/json",
               "Idempotency-Key": str(uuid.uuid4())}
    if trace:
        headers["traceparent"] = f"00-{trace}-{secrets.token_hex(8)}-01"
    request = Request(BASE + path, data=json.dumps(body).encode() if body else None,
                      headers=headers, method=method)
    with opener.open(request, timeout=15) as response:
        return json.load(response)


def internal(url):
    command = ["bash", "scripts/local.sh", "--profile", "observability", "exec", "-T",
               "analytics-metrics", "python", "-c",
               "import sys,urllib.request;sys.stdout.buffer.write(urllib.request.urlopen(sys.argv[1],timeout=5).read())",
               url]
    return json.loads(subprocess.check_output(command, stderr=subprocess.DEVNULL, timeout=15))


def spans(document):
    for batch in document.get("batches", document.get("resourceSpans", [])):
        for scope in batch.get("scopeSpans", batch.get("instrumentationLibrarySpans", [])):
            yield from scope["spans"]


try:
    api("/actuator/prometheus")
except HTTPError as denied:
    assert denied.code in (401, 403), f"Unexpected metrics access status {denied.code}"
else:
    raise AssertionError("A commerce bearer can access operational metrics")

product = api("/api/v1/products", "POST",
              {"sku": "OTEL-" + secrets.token_hex(6), "name": "Lámpara sintética de telemetría",
               "description": "Fixture de observabilidad", "stock": 2, "price": 12.5},
              TRACE)
try:
    for _ in range(45):
        try:
            state = api("/api/v1/synchronization/product/" + product["id"])
            found = list(spans(internal("http://tempo:3200/api/traces/" + TRACE)))
            names = {span["name"] for span in found}
            if {"index.receive", "index.apply", "legacy.embedding"} <= names and state["appliedVersion"] == product["version"]:
                break
        except (HTTPError, subprocess.CalledProcessError):
            pass
        time.sleep(2)
    else:
        raise RuntimeError("Source, inbox, index and embedding trace did not converge")
    assert product["id"] not in json.dumps(found)
    assert product["name"] not in json.dumps(found)
    for _ in range(10):
        targets = internal("http://prometheus:9090/api/v1/targets")["data"]["activeTargets"]
        healthy = {target["labels"]["job"] for target in targets if target["health"] == "up"}
        if healthy == {"source", "search", "analytics", "tempo"}:
            break
        time.sleep(3)
    else:
        raise AssertionError(f"Scrape targets healthy: {healthy}")
    print(json.dumps({"status": "passed", "trace": TRACE, "spans": sorted(names),
                      "targets": sorted(healthy), "indexed_version": state["appliedVersion"]}, indent=2))
finally:
    api(f"/api/v1/products/{product['id']}?version={product['version']}", "DELETE")

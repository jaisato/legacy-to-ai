#!/usr/bin/env python3
"""Narrow real BGE repair smoke. Mutates only its own synthetic product and exact point."""
import datetime
import json
from pathlib import Path
import subprocess
import time
import urllib.parse
import urllib.request
import uuid
from generation_helpers import active_generation

GENERATION = active_generation()

BASE = "http://127.0.0.1:18081/api/v1"
account = json.loads(Path(".local/credentials/demo.json").read_text())["accounts"]["a.admin"]


def source(method, path, data=None):
    request = urllib.request.Request(BASE + path, method=method,
        headers={"Authorization": "Bearer " + account["token"],
                 "Content-Type": "application/json", "Idempotency-Key": str(uuid.uuid4())},
        data=None if data is None else json.dumps(data).encode())
    with urllib.request.urlopen(request, timeout=15) as response:
        body = response.read()
        return json.loads(body) if body else None


def qdrant(operation, data):
    # Credential expansion stays inside the existing service; never enters host argv/logs.
    command = ['bash', 'scripts/local.sh', 'exec', '-T', 'search', 'sh', '-c',
        'curl --fail --silent --show-error -H "api-key: $QDRANT_API_KEY" '
        '-H "Content-Type: application/json" --data-binary @- '
        '"http://qdrant:6333/collections/' + GENERATION['collection'] + '/points/' + operation + '"']
    result = subprocess.run(command, input=json.dumps(data), text=True, capture_output=True, check=True)
    return json.loads(result.stdout)


query = "pantalla monitor profesional de reparación con USB C"

def wait_hit(product):
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        hits = source("GET", "/search?" + urllib.parse.urlencode({"q": query, "limit": 20}))
        if any(hit["source"]["aggregate_id"] == product["id"] and
               hit["source"]["aggregate_version"] == product["version"] for hit in hits):
            return
        time.sleep(.5)
    raise AssertionError("Synthetic product did not become searchable within 120s")


product = None
report = {"checked_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
          "generation": GENERATION,
          "scope": "Single synthetic product, actual warm BGE-M3; no SLA measurement"}
try:
    product = source("POST", "/products", {"sku": "REPAIR-" + uuid.uuid4().hex[:16],
        "name": "Monitor profesional de reparación USB C", "description": query,
        "price": 79.90, "stock": 3})
    wait_hit(product)
    points = qdrant("scroll", {"limit": 10, "with_payload": True, "filter": {"must": [
        {"key": "aggregate_id", "match": {"value": product["id"]}},
        {"key": "aggregate_type", "match": {"value": "product"}}]}})["result"]["points"]
    assert len(points) == 1 and points[0]["payload"]["aggregate_version"] == product["version"]
    point = points[0]["id"]
    qdrant("delete?wait=true", {"points": [point]})
    # Exact point read by list is POST /points, so use a point-ID filtered scroll for the assertion.
    assert not qdrant("scroll", {"filter": {"must": [{"has_id": [point]}]}})["result"]["points"]
    result = subprocess.run(['bash', 'scripts/local.sh', '--profile', 'search', 'run', '--rm',
        '--no-deps', 'maintenance', '--wait-seconds', '600'], text=True, capture_output=True, check=True)
    final = json.loads(result.stdout.strip().splitlines()[-1])
    assert final["phase"] == "complete"
    wait_hit(product)
    assert qdrant("scroll", {"filter": {"must": [{"has_id": [point]}]}})["result"]["points"]
    report.update({"status": "passed", "run_id": final["id"], "lost_point_restored": True,
                   "authorized_current_hit_restored": True})
finally:
    if product:
        source("DELETE", "/products/" + product["id"] + "?version=" + str(product["version"]))
path = Path(".local/phase4-evidence/real-model-repair.json")
path.parent.mkdir(parents=True, exist_ok=True)
path.write_text(json.dumps(report, indent=2) + "\n")
print(json.dumps(report, indent=2))

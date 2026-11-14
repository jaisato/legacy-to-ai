#!/usr/bin/env python3
"""Warm BGE force-backfill smoke; corrupt only the owned synthetic point, keeping metadata intact."""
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


def qdrant(operation, data, method="POST"):
    # Credential expansion stays inside the existing service; never enters host argv/logs.
    command = ['bash', 'scripts/local.sh', 'exec', '-T', 'search', 'sh', '-c',
        'curl --fail --silent --show-error -X ' + method + ' -H "api-key: $QDRANT_API_KEY" '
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
          "scope": "Single corrupted synthetic point, full source-driven force backfill, actual warm BGE-M3; no SLA measurement"}
try:
    product = source("POST", "/products", {"sku": "REPAIR-" + uuid.uuid4().hex[:16],
        "name": "Monitor profesional de reparación USB C", "description": query,
        "price": 79.90, "stock": 3})
    wait_hit(product)
    points = qdrant("scroll", {"limit": 10, "with_payload": True, "with_vector": True, "filter": {"must": [
        {"key": "aggregate_id", "match": {"value": product["id"]}},
        {"key": "aggregate_type", "match": {"value": "product"}}]}})["result"]["points"]
    assert len(points) == 1 and points[0]["payload"]["aggregate_version"] == product["version"]
    point = points[0]["id"]
    original = points[0]["vector"]
    assert len(original) == 1024 and any(value != 0 for value in original)
    qdrant("vectors?wait=true", {"points": [{"id": point, "vector": [-value for value in original]}]}, method="PUT")
    corrupted = qdrant("scroll", {"with_payload": True, "with_vector": True,
        "filter": {"must": [{"has_id": [point]}]}})["result"]["points"][0]
    assert corrupted["payload"] == points[0]["payload"]
    assert sum(a*b for a, b in zip(original, corrupted["vector"])) < -0.99
    result = subprocess.run(['bash', 'scripts/local.sh', 'run', '--rm', '--no-deps',
        '--entrypoint', 'python', 'maintenance', '/recover.py', 'backfill', '--wait-seconds', '600'],
        text=True, capture_output=True, check=True)
    final = json.loads(result.stdout.strip().splitlines()[-1])
    assert final["status"] == "complete" and final["outcome"] == "backfill_complete"
    wait_hit(product)
    restored = qdrant("scroll", {"with_vector": True,
        "filter": {"must": [{"has_id": [point]}]}})["result"]["points"][0]["vector"]
    similarity = sum(a*b for a, b in zip(original, restored))
    assert similarity > 0.999
    report.update({"status": "passed", "run_id": final["id"], "intact_metadata_wrong_vector_restored": True, "cosine_to_original": similarity,
                   "authorized_current_hit_restored": True})
finally:
    if product:
        source("DELETE", "/products/" + product["id"] + "?version=" + str(product["version"]))
path = Path(".local/phase4-evidence/real-model-backfill.json")
path.parent.mkdir(parents=True, exist_ok=True)
path.write_text(json.dumps(report, indent=2) + "\n")
print(json.dumps(report, indent=2))

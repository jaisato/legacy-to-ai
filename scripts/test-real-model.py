#!/usr/bin/env python3
"""Explicit local BGE-M3 pipeline check; synthetic data, never prints credentials."""
import datetime
import json
from pathlib import Path
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

BASE = "http://127.0.0.1:18081/api/v1"
accounts = json.loads(Path(".local/credentials/demo.json").read_text())["accounts"]
created = []
report = {"checked_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
          "model": "bge-m3:567m", "manifest": "7907646426070047a77226ac3e684fbbe8410524f7b4a74d02837e43f2146bab",
          "scope": "Synthetic local integration evidence; phase 8 acceptance targets not measured", "cases": []}


def call(method, path, body=None, account="a.admin"):
    request = urllib.request.Request(BASE + path, method=method,
        headers={"Authorization": "Bearer " + accounts[account]["token"],
                 "Content-Type": "application/json", "Idempotency-Key": str(uuid.uuid4())},
        data=None if body is None else json.dumps(body).encode())
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return json.load(response)
    except urllib.error.HTTPError as error:
        raise RuntimeError("Local API returned HTTP " + str(error.code)) from None


def search(query, account="a.admin"):
    return call("GET", "/search?" + urllib.parse.urlencode({"q": query, "limit": 20}), account=account)


def await_version(product, query, started):
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        try:
            hits = search(query)
            matching = [hit for hit in hits if hit["source"]["aggregate_id"] == product["id"]]
            assert all(hit["source"]["aggregate_version"] == product["version"] for hit in matching), "Stale source version visible"
            if matching:
                return hits, round(time.monotonic() - started, 3)
        except RuntimeError:
            pass  # Temporary startup/unavailability must be distinct from empty evidence.
        time.sleep(.5)
    raise AssertionError("Current source version did not become searchable within 120 seconds")


try:
    cases = [
        ("Auriculares inalámbricos", "Auriculares Bluetooth con cancelación activa de ruido y micrófono para videollamadas", "escuchar música sin cables y aislar ruido"),
        ("Cafetera espresso", "Cafetera para preparar café molido con bomba de presión y vaporizador de leche", "preparar un capuchino por la mañana"),
        ("Silla ergonómica", "Silla de oficina con respaldo lumbar regulable para trabajar sentado cómodamente", "asiento cómodo para trabajar en escritorio"),
    ]
    for name, description, query in cases:
        body = {"sku": "BGE-" + uuid.uuid4().hex[:16], "name": name, "description": description, "price": 79.90, "stock": 20}
        started = time.monotonic()
        product = call("POST", "/products", body)
        created.append(product)
        hits, freshness = await_version(product, query, started)
        rank = next(i + 1 for i, hit in enumerate(hits) if hit["source"]["aggregate_id"] == product["id"])
        report["cases"].append({"query": query, "rank": rank, "create_visible_seconds": freshness})
        assert not any(hit["source"]["aggregate_id"] == product["id"] for hit in search(query, "b.admin")), "Cross-tenant result"
    product = created[0]
    changed = {"sku": product["sku"], "name": "Auriculares de estudio renovados", "description": "Auriculares Bluetooth con aislamiento acústico y micrófono profesional", "price": 89.90, "stock": 10, "version": product["version"]}
    started = time.monotonic()
    updated = call("PUT", "/products/" + product["id"], changed)
    created[0] = updated
    _, report["update_visible_seconds"] = await_version(updated, cases[0][2], started)
    call("DELETE", "/products/" + updated["id"] + "?version=" + str(updated["version"]))
    created.pop(0)
    assert not any(hit["source"]["aggregate_id"] == updated["id"] for hit in search(cases[0][2])), "Deleted result visible during index lag"
    report.update({"tenant_isolation": "passed", "current_version": "passed", "delete_visibility": "passed", "status": "passed"})
finally:
    for product in created:
        call("DELETE", "/products/" + product["id"] + "?version=" + str(product["version"]))

path = Path(".local/phase3-evidence/real-model-search.json")
path.parent.mkdir(parents=True, exist_ok=True)
path.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n")
print(json.dumps(report, indent=2, ensure_ascii=False))

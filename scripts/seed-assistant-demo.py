#!/usr/bin/env python3
"""Create one cancelled order for the local synthetic customer, only when none exists."""
import json
from pathlib import Path
import urllib.request

BASE = "http://127.0.0.1:18081/api/v1"
accounts = json.loads(Path(".local/credentials/demo.json").read_text())["accounts"]


def call(method, path, body=None, key=None, account="a.customer"):
    headers = {"Authorization": "Bearer " + accounts[account]["token"], "Content-Type": "application/json"}
    if key:
        headers["Idempotency-Key"] = key
    req = urllib.request.Request(BASE + path, method=method, headers=headers,
        data=None if body is None else json.dumps(body).encode())
    with urllib.request.urlopen(req, timeout=15) as response:
        return json.load(response)


orders = call("GET", "/orders")
if not orders:
    customers = [c for c in call("GET", "/customers", account="a.admin") if c["email"] == "a.cliente@example.test"]
    assert len(customers) == 1, "Expected the original synthetic demo customer"
    call("GET", "/customers/" + customers[0]["id"])
    product = next(p for p in call("GET", "/products") if p["stock"] > 0)
    order = call("POST", "/orders", {"customerId": customers[0]["id"], "lines": [{"productId": product["id"], "quantity": 1}]}, "phase6-native-demo-create-v1")
    try:
        call("PUT", "/orders/" + order["id"] + "/status", {"status": "CANCELLED", "version": order["version"]}, "phase6-native-demo-cancel-v1", account="a.operator")
    except Exception:
        # Do not conceal an incomplete cancellation: preserve the ID for explicit recovery.
        Path(".local/phase6-evidence/demo-order-needs-cancel.json").write_text(json.dumps({"id": order["id"], "version": order["version"]}) + "\n")
        raise
    print("Created and cancelled one synthetic demo order; stock restored.")
else:
    print("The synthetic customer already has an order; no writes needed.")

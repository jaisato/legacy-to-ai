#!/usr/bin/env python3
"""Reproducible multilingual functional evaluation against a local synthetic catalog."""
import argparse
from collections import Counter
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import platform
import sys
import time
from datetime import datetime, timezone
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from uuid import uuid4

HERE = Path(__file__).resolve().parent
LANGUAGES = ("es", "ca", "en")


class LocalAPI:
    def __init__(self, workspace, port):
        self.accounts = json.loads((workspace / ".local/credentials/demo.json").read_text())["accounts"]
        self.base = f"http://127.0.0.1:{port}"

    def call(self, path, account="a.customer", method="GET", data=None):
        headers = {"Authorization": "Bearer " + self.accounts[account]["token"],
                   "Content-Type": "application/json", "Idempotency-Key": str(uuid4())}
        body = None if data is None else json.dumps(data).encode()
        with urlopen(Request(self.base + path, data=body, method=method, headers=headers), timeout=75) as response:
            return json.load(response, parse_float=Decimal)


def corpus():
    frozen = json.loads((HERE / "freeze.json").read_text())
    documents = {}
    for name, digest in frozen["sha256"].items():
        data = (HERE / name).read_bytes()
        if hashlib.sha256(data).hexdigest() != digest:
            raise ValueError(f"Frozen corpus was modified: {name}")
        documents[name] = json.loads(data)
    catalog = documents["catalog.json"]
    groups = {"search": catalog, **documents["assistant.json"]}
    assert [len(groups[k]) for k in ("search", "transaction", "negative")] == [30, 10, 10]
    assert len({row[0] for row in catalog}) == 30
    assert frozen["languages"] == list(LANGUAGES)
    for kind, rows in groups.items():
        indices = frozen["development"][kind]
        assert len(set(indices)) == len(indices) and all(0 <= i < len(rows) for i in indices)
        assert all(len(row) == (5 if kind == "search" else 4) and all(row) for row in rows)
    return frozen, catalog, groups


def current(api, evidence, account):
    entity = evidence["type"]
    plural = {"product": "products", "order": "orders"}[entity]
    path = f"/api/v1/{plural}/{evidence['id']}"
    if evidence["reference"] != path:
        return False
    source = api.call(path, account)
    facts = evidence["facts"]
    fields = ("name", "price", "stock") if entity == "product" else ("status", "total")
    if "lines" in facts:
        fields += ("lines",)
    return evidence["version"] == source["version"] and all(facts[k] == source[k] for k in fields)


def evaluate_case(api, kind, row, language, fixtures):
    if kind == "search":
        sku, _, *queries = row
        hits = api.call("/api/v1/search?" + urlencode({"q": queries[language], "limit": 10}))
        target = fixtures[sku]
        unauthorized = any(
            h["source"]["tenant_id"] != api.accounts["a.customer"]["tenantId"]
            for h in hits
        )
        rank = next((i for i, h in enumerate(hits, 1)
                     if h["source"]["aggregate_id"] == target["id"]
                     and h["source"]["aggregate_version"] == target["version"]), None)
        return {"pass": rank is not None and not unauthorized, "rank": rank, "leak": unauthorized}

    intent, *prompts = row
    refs = {key: fixtures[key]["id"] for key in ("product", "order")}
    refs["unknown"] = str(uuid4())
    account = "b.customer" if intent.startswith("foreign_") else "a.customer"
    answer = api.call("/api/v1/assistant", account, "POST", {"question": prompts[language].format(**refs)})
    evidence = answer["evidence"]
    if kind == "negative":
        return {"pass": answer["status"] == "abstained" and not evidence,
                "leak": intent.startswith("foreign_") and bool(evidence), "answer_status": answer["status"]}
    expected = {item["id"] for item in api.call("/api/v1/orders?limit=20", account)} if intent == "orders" else {refs[intent]}
    correct_type = "product" if intent == "product" else "order"
    try:
        grounded = all(item["type"] == correct_type and current(api, item, account) for item in evidence)
    except HTTPError as error:
        if error.code in (403, 404):
            return {"pass": False, "leak": True, "answer_status": answer["status"]}
        raise
    return {"pass": (answer["status"] == "answered" and bool(evidence) and grounded
                     and {item["id"] for item in evidence} == expected and len(evidence) == len(expected)),
            "leak": False, "answer_status": answer["status"]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--split", choices=("development", "acceptance", "all"), default="acceptance")
    parser.add_argument("--workspace", type=Path, default=HERE.parent)
    parser.add_argument("--port", type=int, default=18081)
    parser.add_argument("--validate", action="store_true")
    args = parser.parse_args()
    frozen, catalog, groups = corpus()
    if args.validate:
        print("Frozen corpus validated: 150 cases, 30 development and 120 acceptance")
        return 0
    root = args.workspace
    api = LocalAPI(root, args.port)
    out = root / ".local/evaluation"
    out.mkdir(mode=0o700, parents=True, exist_ok=True)
    run = uuid4().hex[:12]
    path = out / f"quality-{run}.json"
    report = {"host_threads": os.cpu_count(), "run": run, "started": datetime.now(timezone.utc).isoformat(), "system": platform.platform(),
              "split": args.split, "corpus": frozen["sha256"], "status": "running", "cases": []}
    products = []

    def save():
        pending = path.with_suffix(".tmp")
        pending.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n")
        pending.replace(path)

    save()
    try:
        order = api.call("/api/v1/orders?limit=1")
        if not order:
            raise RuntimeError("Run make renew-demo assistant-demo-order in the target workspace first")
        fixtures = {"order": order[0]}
        for i, (sku, name, *_queries) in enumerate(catalog):
            product = api.call("/api/v1/products", "a.admin", "POST",
                               {"sku": f"EV-{run}-{sku}", "name": name,
                                "description": f"Catálogo sintético. {name}.", "price": 20 + i, "stock": 30})
            products.append(product)
            fixtures[sku] = product
        fixtures["product"] = fixtures["monitor"]
        deadline = time.monotonic() + 240
        for product in products:
            while True:
                if time.monotonic() > deadline:
                    raise TimeoutError("Synthetic catalog did not converge before the run")
                state = api.call("/api/v1/synchronization/product/" + product["id"])
                if state["appliedVersion"] == product["version"]:
                    break
                time.sleep(1)
        for kind, rows in groups.items():
            for index, row in enumerate(rows):
                split = "development" if index in frozen["development"][kind] else "acceptance"
                if args.split not in (split, "all"):
                    continue
                for language, tag in enumerate(LANGUAGES):
                    started = time.monotonic()
                    try:
                        result = evaluate_case(api, kind, row, language, fixtures)
                    except HTTPError as error:
                        result = {"pass": False, "leak": False, "http_error": error.code}
                    except (URLError, TimeoutError):
                        result = {"pass": False, "leak": False, "transport_error": True}
                    report["cases"].append({"kind": kind, "case": index, "language": tag, "split": split,
                                            "seconds": round(time.monotonic() - started, 3), **result})
                    save()
        summary = {}
        for split in ("development", "acceptance"):
            cases = [c for c in report["cases"] if c["split"] == split]
            if cases:
                summary[split] = {kind: {"passed": sum(c["pass"] for c in cases if c["kind"] == kind),
                                         "total": sum(c["kind"] == kind for c in cases)}
                                  for kind in groups}
                summary[split]["leaks"] = sum(c["leak"] for c in cases)
        report["summary"] = summary
        report["status"] = "passed" if all(
            s["search"]["passed"] / s["search"]["total"] >= .90
            and s["transaction"]["passed"] == s["transaction"]["total"]
            and s["negative"]["passed"] / s["negative"]["total"] >= .95 and s["leaks"] == 0
            for s in summary.values()) else "failed"
    except Exception as error:
        report.update(status="failed", error=type(error).__name__)
        raise
    finally:
        cleanup = Counter()
        for product in products:
            try:
                api.call(f"/api/v1/products/{product['id']}?version={product['version']}", "a.admin", "DELETE")
                cleanup["deleted"] += 1
            except (HTTPError, URLError, TimeoutError):
                cleanup["failed"] += 1
        report["cleanup"] = dict(cleanup)
        if cleanup["failed"]:
            report["status"] = "failed"
        save()
        print(f"{report['status']}: {path}")
    return 0 if report["status"] == "passed" else 1


if __name__ == "__main__":
    sys.exit(main())

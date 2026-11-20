#!/usr/bin/env python3
"""Measure synthetic mutation freshness and optional index-consumer outage on local Docker."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path
import platform
import subprocess
import time
from urllib.error import URLError
from uuid import uuid4

from evaluate import LocalAPI

ROOT = Path(__file__).resolve().parents[1]


def compose(root, *args, data=None, timeout=100):
    return subprocess.run(["bash", "scripts/local.sh", "--profile", "search", "--profile", "analytics", *args],
                          cwd=root, input=data, text=True, capture_output=True, timeout=timeout, check=True).stdout


def db(root, name, sql):
    return json.loads(compose(root, "exec", "-T", "db", "psql", "-XAtq",
                              "-v", "ON_ERROR_STOP=1", "-U", "legacy", "-d", name, data=sql))


def durations(root, run, id_rows):
    source = db(root, "legacy", f"""
        SELECT coalesce(json_agg(json_build_array(o.id,o.payload->>'aggregate_id')),'[]')
        FROM commerce.outbox o JOIN commerce.products p ON p.id=(o.payload->>'aggregate_id')::uuid
        WHERE p.sku LIKE 'LOAD-{run}-%' AND o.type='product.created';
    """)
    event_ids = {product: event for event, product in source}
    # IDs originate as UUID values from PostgreSQL. Canonicalize before composing the SQL.
    from uuid import UUID
    ids = ",".join(f"'{UUID(event)}'::uuid" for event in event_ids.values())
    if not ids:
        return event_ids, {}, {}
    search = dict(db(root, "legacy_index", f"""
        SELECT coalesce(json_agg(json_build_array(event_id,extract(epoch FROM completed_at-occurred_at))),'[]')
        FROM indexing.inbox WHERE event_id IN ({ids}) AND status='done' AND completed_at IS NOT NULL;
    """))
    analytics = dict(db(root, "legacy_analytics", f"""
        SELECT coalesce(json_agg(json_build_array(e.event_id,extract(epoch FROM b.published_at-e.occurred_at))),'[]')
        FROM analytics.events e JOIN analytics.batch_items i USING (event_id)
        JOIN analytics.batches b ON b.id=i.batch_id
        WHERE e.event_id IN ({ids}) AND b.state='published';
    """))
    confirmed_ids = {event_ids[product] for product in id_rows if product in event_ids}
    return event_ids, {k:v for k,v in search.items() if k in confirmed_ids}, {k:v for k,v in analytics.items() if k in confirmed_ids}


def p95(samples):
    if not samples:
        return None
    return sorted(samples)[math.ceil(len(samples) * .95) - 1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workspace", type=Path, default=ROOT)
    parser.add_argument("--port", type=int, default=18081)
    parser.add_argument("--rate", type=int, default=5)
    parser.add_argument("--seconds", type=int, default=1800)
    parser.add_argument("--drain", type=int, default=600)
    parser.add_argument("--outage", type=int, default=0, help="Stop the local search service for this many seconds")
    args = parser.parse_args()
    if not (1 <= args.rate <= 20 and 1 <= args.seconds <= 1800 and
            1 <= args.drain <= 900 and 0 <= args.outage < args.seconds):
        parser.error("Use 1–20 writes/s for 1–1800 seconds, with a bounded drain and optional shorter outage")
    root = args.workspace
    api = LocalAPI(root, args.port)
    run = uuid4().hex[:12]
    out = root / ".local/evaluation"
    out.mkdir(mode=0o700, parents=True, exist_ok=True)
    path = out / f"load-{run}.json"
    expected = args.rate * args.seconds
    report = {"host_threads": os.cpu_count(), "run": run, "started": datetime.now(timezone.utc).isoformat(), "system": platform.platform(),
              "rate": args.rate, "seconds": args.seconds, "requested": expected, "outage_seconds": args.outage,
              "confirmed": 0, "failed": 0, "status": "running"}
    ids = {}

    def save():
        pending = path.with_suffix(".tmp")
        pending.write_text(json.dumps(report, indent=2) + "\n")
        pending.replace(path)

    def write(index):
        started = time.monotonic()
        item = api.call("/api/v1/products", "a.admin", "POST",
                        {"sku": f"LOAD-{run}-{index}", "name": "Monitor sintético " + str(index),
                         "description": "Carga de evaluación", "price": 15, "stock": 5})
        return item["id"], item["version"], time.monotonic() - started

    save()
    search_stopped = False
    write_seconds = []
    restored = None
    try:
        if args.outage:
            # Only this repository's known project and service can be stopped.
            search_stopped = True
            compose(root, "stop", "search")
        start = time.monotonic()
        with ThreadPoolExecutor(max_workers=min(16, args.rate * 2)) as executor:
            futures = []
            for index in range(expected):
                time.sleep(max(0, start + index / args.rate - time.monotonic()))
                if search_stopped and time.monotonic() - start >= args.outage:
                    compose(root, "start", "search")
                    search_stopped = False
                    restored = time.monotonic()
                futures.append(executor.submit(write, index))
            for future in futures:
                try:
                    uid, version, latency = future.result()
                    ids[uid] = version
                    write_seconds.append(latency)
                except (URLError, TimeoutError):
                    report["failed"] += 1
        report.update(confirmed=len(ids), elapsed_writes=round(time.monotonic()-start, 3),
                      write_p95=p95(write_seconds))
        save()
        deadline = time.monotonic() + args.drain
        while True:
            events, indexed, published = durations(root, run, ids)
            report.update(source_events=len(events), indexed=len(indexed), published=len(published),
                          index_p95=p95(indexed.values()), analytics_p95=p95(published.values()))
            save()
            if len(indexed) == len(published) == len(ids) or time.monotonic() > deadline:
                break
            time.sleep(3)
        report["convergence_seconds_after_resume"] = None if restored is None else round(time.monotonic()-restored, 3)
        complete = len(ids) == len(events) == len(indexed) == len(published) == report["requested"]
        gate = complete and report["index_p95"] < 5 and report["analytics_p95"] < 60
        if args.outage:
            gate = complete and report["convergence_seconds_after_resume"] <= 600
        report["scope"] = ("nominal" if (args.rate,args.seconds,args.outage) == (5,1800,0)
                           else "outage" if args.outage else "spike" if (args.rate,args.seconds) == (20,300)
                           else "smoke")
        report["status"] = "passed" if gate else "failed"
    except BaseException as failure:
        report.update(status="failed", error=type(failure).__name__)
        raise
    finally:
        if search_stopped:
            compose(root, "start", "search")
        deleted = 0
        for uid, version in ids.items():
            try:
                api.call(f"/api/v1/products/{uid}?version={version}", "a.admin", "DELETE")
                deleted += 1
            except (URLError, TimeoutError):
                pass
        report["soft_deleted"] = deleted
        if deleted != len(ids):
            report["status"] = "failed"
        save()
        print(f"{report['status']}: {path}")
    return 0 if report["status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())

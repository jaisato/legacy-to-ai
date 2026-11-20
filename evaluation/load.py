#!/usr/bin/env python3
"""Measure synthetic mutation freshness and optional index-consumer outage on local Docker."""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path
import platform
import re
import subprocess
import time
from urllib.error import HTTPError, URLError
from uuid import uuid4

from evaluate import LocalAPI

ROOT = Path(__file__).resolve().parents[1]


def compose(root, project, *args, data=None, timeout=100):
    return subprocess.run(["bash", "scripts/local.sh", "--profile", "search", "--profile", "analytics", *args],
                          cwd=root, input=data, text=True, capture_output=True, timeout=timeout, check=True,
                          env=os.environ | {"LEGACY_LOCAL_PROJECT": project}).stdout


def db(root, project, name, sql):
    return json.loads(compose(root, project, "exec", "-T", "db", "psql", "-XAtq",
                              "-v", "ON_ERROR_STOP=1", "-U", "legacy", "-d", name, data=sql))


def durations(root, project, run, id_rows):
    source = db(root, project, "legacy", f"""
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
    search = {event: (latency, at) for event, latency, at in db(root, project, "legacy_index", f"""
        SELECT coalesce(json_agg(json_build_array(event_id,
            extract(epoch FROM completed_at-occurred_at),extract(epoch FROM completed_at))),'[]')
        FROM indexing.inbox WHERE event_id IN ({ids}) AND status='done' AND completed_at IS NOT NULL;
    """)}
    analytics = dict(db(root, project, "legacy_analytics", f"""
        SELECT coalesce(json_agg(json_build_array(e.event_id,extract(epoch FROM b.published_at-e.occurred_at))),'[]')
        FROM analytics.events e JOIN analytics.batch_items i USING (event_id)
        JOIN analytics.batches b ON b.id=i.batch_id
        WHERE e.event_id IN ({ids}) AND b.state='published';
    """))
    confirmed_ids = {event_ids[product] for product in id_rows if product in event_ids}
    return event_ids, {k:v for k,v in search.items() if k in confirmed_ids}, {k:v for k,v in analytics.items() if k in confirmed_ids}


def p95(samples):
    values = sorted(samples)
    if not values:
        return None
    return values[math.ceil(len(values) * .95) - 1]


def failure_type(failure):
    return f"http_{failure.code}" if isinstance(failure, HTTPError) else type(failure).__name__


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workspace", type=Path, default=ROOT)
    parser.add_argument("--project", default="legacy-to-ai",
                        help="Compose project name for the matching local workspace and port")
    parser.add_argument("--port", type=int, default=18081)
    parser.add_argument("--rate", type=int, default=5)
    parser.add_argument("--seconds", type=int, default=1800)
    parser.add_argument("--drain", type=int, default=600)
    parser.add_argument("--outage", type=int, default=0, help="Stop the local search service for this many seconds")
    args = parser.parse_args()
    if not (1 <= args.rate <= 20 and 1 <= args.seconds <= 1800 and
            1 <= args.drain <= 900 and 0 <= args.outage < args.seconds):
        parser.error("Use 1–20 writes/s for 1–1800 seconds, with a bounded drain and optional shorter outage")
    if args.project != "legacy-to-ai" and not re.fullmatch(r"legacy-to-ai-eval-[a-z0-9-]+", args.project):
        parser.error("Use legacy-to-ai or a dedicated legacy-to-ai-eval-* Docker project")
    root = args.workspace.resolve()
    status = compose(root, args.project, "port", "app", "8080").strip()
    if status != f"127.0.0.1:{args.port}":
        parser.error("The selected local project does not publish its app on that loopback port")
    if not (root / ".local/credentials/demo.json").is_file():
        parser.error("Seed the synthetic demo accounts in the selected workspace first")
    subprocess.run(["bash", "scripts/seed.sh", "--renew-tokens"], cwd=root, check=True,
                   capture_output=True, timeout=90,
                   env=os.environ | {"LEGACY_LOCAL_PROJECT": args.project})
    api = LocalAPI(root, args.port)
    api.call("/api/v1/products", "a.admin")
    run = uuid4().hex[:12]
    out = root / ".local/evaluation"
    out.mkdir(mode=0o700, parents=True, exist_ok=True)
    path = out / f"load-{run}.json"
    expected = args.rate * args.seconds
    report = {"host_threads": os.cpu_count(), "run": run, "started": datetime.now(timezone.utc).isoformat(), "system": platform.platform(),
              "rate": args.rate, "seconds": args.seconds, "requested": expected, "outage_seconds": args.outage,
              "project": args.project, "images": {
                  service: subprocess.check_output(
                      ["docker", "inspect", "--format", "{{.Image}}",
                       compose(root, args.project, "ps", "-q", service).strip()],
                      text=True, timeout=10).strip()
                  for service in ("app", "search", "ollama", "analytics-ingest", "analytics-code")
              },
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
    write_errors = Counter()
    restart_at = None
    outage_products = set()
    try:
        if args.outage:
            # Only this repository's known project and service can be stopped.
            search_stopped = True
            compose(root, args.project, "stop", "search")
        start = time.monotonic()
        with ThreadPoolExecutor(max_workers=min(16, args.rate * 2)) as executor:
            futures = []
            for index in range(expected):
                time.sleep(max(0, start + index / args.rate - time.monotonic()))
                if search_stopped and time.monotonic() - start >= args.outage:
                    restart_at = db(root, args.project, "legacy_index",
                                    "SELECT extract(epoch FROM clock_timestamp());")
                    compose(root, args.project, "start", "search")
                    search_stopped = False
                futures.append(executor.submit(write, index))
            for index, future in enumerate(futures):
                try:
                    uid, version, latency = future.result()
                    ids[uid] = version
                    if index < args.outage * args.rate:
                        outage_products.add(uid)
                    write_seconds.append(latency)
                except (URLError, TimeoutError) as failure:
                    write_errors[failure_type(failure)] += 1
        report.update(confirmed=len(ids), failed=sum(write_errors.values()), write_errors=write_errors,
                      elapsed_writes=round(time.monotonic()-start, 3), write_p95=p95(write_seconds))
        save()
        deadline = time.monotonic() + args.drain
        while True:
            events, indexed, published = durations(root, args.project, run, ids)
            report.update(source_events=len(events), indexed=len(indexed), published=len(published),
                          index_p95=p95(row[0] for row in indexed.values()), analytics_p95=p95(published.values()))
            save()
            if len(indexed) == len(published) == len(ids) or time.monotonic() > deadline:
                break
            time.sleep(3)
        backlog = {events[product] for product in outage_products if product in events}
        recovered = backlog & indexed.keys()
        recovery = None
        if restart_at is not None and recovered and len(recovered) == len(backlog):
            recovery = round(max(0, max(indexed[event][1] for event in recovered) - restart_at), 3)
        report.update(outage_backlog=len(backlog), outage_backlog_recovered=len(recovered),
                      convergence_seconds_after_resume=recovery)
        complete = len(ids) == len(events) == len(indexed) == len(published) == report["requested"]
        gate = complete and report["index_p95"] < 5 and report["analytics_p95"] < 60
        if args.outage:
            gate = complete and recovery is not None and recovery <= 600
        report["scope"] = ("nominal" if (args.rate,args.seconds,args.outage) == (5,1800,0)
                           else "outage" if args.outage else "spike" if (args.rate,args.seconds) == (20,300)
                           else "smoke")
        report["status"] = "passed" if gate else "failed"
    except BaseException as failure:
        report.update(status="failed", error=type(failure).__name__)
        raise
    finally:
        if search_stopped:
            compose(root, args.project, "start", "search")
        deleted = 0
        cleanup_errors = Counter()
        for uid, version in ids.items():
            try:
                api.call(f"/api/v1/products/{uid}?version={version}", "a.admin", "DELETE")
                deleted += 1
            except (URLError, TimeoutError) as failure:
                cleanup_errors[failure_type(failure)] += 1
        report.update(soft_deleted=deleted, cleanup_errors=cleanup_errors)
        if deleted != len(ids):
            report["status"] = "failed"
        save()
        print(f"{report['status']}: {path}")
    return 0 if report["status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())

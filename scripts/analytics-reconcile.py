#!/usr/bin/env python3
"""Compare an immutable source cut to an independent DuckDB/Iceberg query."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import time
import uuid


def command(service, arguments, environment):
    name = 'legacy-reconcile-' + uuid.uuid4().hex
    try:
        result = subprocess.run(['bash', 'scripts/local.sh', 'run', '--rm', '--no-deps', '--name', name,
                                 service, *arguments], env=environment, text=True, capture_output=True, timeout=90)
    except subprocess.TimeoutExpired:
        subprocess.run(['docker', 'rm', '-f', name], capture_output=True, timeout=15, check=False)
        raise RuntimeError('Reconciliation command timed out; retry the same baseline UUID') from None
    if result.returncode:
        raise RuntimeError('Reconciliation service unavailable; retry the same baseline UUID')
    for line in reversed(result.stdout.splitlines()):
        try:
            value = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(value, dict) and 'groups' in value:
            return value
    raise RuntimeError('Reconciliation response did not contain grouped facts')


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--baseline', default=os.environ.get('BASELINE_ID') or None)
    parser.add_argument('--timeout', type=int, default=300)
    args = parser.parse_args()
    if not 1 <= args.timeout <= 3600:
        parser.error('timeout must be between 1 and 3600 seconds')
    identity = str(uuid.UUID(args.baseline)) if args.baseline else str(uuid.uuid4())
    folder = Path('.local/phase5-evidence/reconciliation') / identity
    folder.mkdir(parents=True, exist_ok=True)
    environment = dict(os.environ, BASELINE_ID=identity)
    print(json.dumps({'baseline_id': identity, 'evidence': str(folder)}), flush=True)
    source = command('analytics-admin', ['create'], environment)
    (folder / 'source.json').write_text(json.dumps(source, indent=2) + '\n')
    deadline = time.monotonic() + args.timeout
    last = None
    while time.monotonic() < deadline:
        try:
            actual = command('analytics-query', ['query.py', '--baseline', identity], environment)
            last = actual
            (folder / 'iceberg.json').write_text(json.dumps(actual, indent=2) + '\n')
            count = sum(group['entities'] for group in actual['groups'])
            if count > source['item_count']:
                raise RuntimeError('Iceberg baseline contains duplicate/unexpected rows')
            if count == source['item_count']:
                if actual['groups'] != source['groups']:
                    raise RuntimeError('Source/Iceberg grouped facts differ')
                report = {'baseline_id': identity, 'matched': True, 'items': count,
                          'metadata_location': actual['metadata_location']}
                (folder / 'report.json').write_text(json.dumps(report, indent=2) + '\n')
                print(json.dumps(report), flush=True)
                return
        except RuntimeError as error:
            if 'service unavailable' not in str(error):
                raise
        time.sleep(min(5, max(0, deadline - time.monotonic())))
    (folder / 'report.json').write_text(json.dumps({'baseline_id': identity, 'matched': False,
        'reason': 'timeout', 'source_items': source['item_count'], 'last_query': last}, indent=2) + '\n')
    raise SystemExit('Source/Iceberg reconciliation timed out; evidence and baseline UUID retained')


if __name__ == '__main__':
    main()

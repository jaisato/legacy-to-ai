#!/usr/bin/env python3
"""Explicit, idempotent source baseline; never reconstruct old events from current state."""
import argparse
import json
import os
import urllib.error
import urllib.request
import uuid


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('action', choices=['create', 'get'])
    parser.add_argument('--id', default=os.environ.get('BASELINE_ID') or None)
    args = parser.parse_args()
    if args.action == 'get' and not args.id:
        parser.error('get requires --id or BASELINE_ID')
    identity = str(uuid.UUID(args.id)) if args.id else str(uuid.uuid4())
    token = os.environ.get('ANALYTICS_ADMIN_TOKEN', '')
    if len(token) < 32:
        raise SystemExit('A dedicated analytics admin credential is required')
    print(json.dumps({'baseline_id': identity, 'action': args.action}), flush=True)
    request = urllib.request.Request('http://app:8080/internal/v1/analytics/baselines/' + identity,
        method='PUT' if args.action == 'create' else 'GET',
        headers={'Authorization': 'Bearer ' + token})
    try:
        with urllib.request.urlopen(request, timeout=45) as response:
            body = response.read(16 * 1024 * 1024 + 1)
            if len(body) > 16 * 1024 * 1024:
                raise SystemExit('Baseline result exceeds response bound; inspect the printed UUID')
            print(json.dumps(json.loads(body)), flush=True)
    except urllib.error.HTTPError as error:
        raise SystemExit('Baseline API returned HTTP ' + str(error.code) + '; inspect/retry the printed UUID') from None
    except (urllib.error.URLError, TimeoutError, ConnectionError):
        raise SystemExit('Baseline outcome unavailable; inspect/retry the printed UUID') from None


if __name__ == '__main__':
    main()

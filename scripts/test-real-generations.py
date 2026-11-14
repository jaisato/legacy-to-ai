#!/usr/bin/env python3
"""Actual warm pinned-BGE active→v3, retained updates/deletes and rollback smoke. No SLA claim."""
import datetime
import json
from pathlib import Path
import subprocess
import time
import urllib.parse
import urllib.request
import urllib.error
import uuid

account = json.loads(Path('.local/credentials/demo.json').read_text())['accounts']['a.admin']
BASE = 'http://127.0.0.1:18081/api/v1'
query = 'pantalla monitor profesional generaciones USB C'


def source(method, path, body=None):
    request = urllib.request.Request(BASE + path, method=method,
        headers={'Authorization': 'Bearer ' + account['token'], 'Content-Type': 'application/json',
                 'Idempotency-Key': str(uuid.uuid4())},
        data=None if body is None else json.dumps(body).encode())
    with urllib.request.urlopen(request, timeout=15) as response:
        raw = response.read()
        return json.loads(raw) if raw else None


def cli(kind, *args):
    result = subprocess.run(['bash', 'scripts/local.sh', 'run', '--rm', '--no-deps', '--entrypoint',
        'python', 'maintenance', '/generations.py', kind, *args], capture_output=True, text=True)
    lines = result.stdout.strip().splitlines()
    if lines:
        report.setdefault('cli', []).append({'kind': kind, 'result': json.loads(lines[-1])})
    if result.returncode:
        raise RuntimeError('Generation CLI failed: ' + kind + '; inspect recorded request identity')
    return json.loads(lines[-1])


def points(collection, product):
    # Credentials expand inside the existing service and never enter host argv/logs.
    command = ['bash', 'scripts/local.sh', 'exec', '-T', 'search', 'sh', '-c',
        'curl --fail --silent --show-error -H "api-key: $QDRANT_API_KEY" '
        '-H "Content-Type: application/json" --data-binary @- '
        '"http://qdrant:6333/collections/' + collection + '/points/scroll"']
    body = {'limit': 20, 'with_payload': True, 'with_vector': False, 'filter': {'must': [
        {'key': 'aggregate_id', 'match': {'value': product['id']}},
        {'key': 'aggregate_type', 'match': {'value': 'product'}}]}}
    return json.loads(subprocess.run(command, input=json.dumps(body), capture_output=True,
        text=True, check=True).stdout)['result']['points']


def wait_hit(product):
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        # HTTP failures are preserved, never hidden behind retry-on-error.
        hits = source('GET', '/search?' + urllib.parse.urlencode({'q': query, 'limit': 20}))
        if any(hit['source']['aggregate_id'] == product['id'] and
               hit['source']['aggregate_version'] == product['version'] for hit in hits):
            return
        time.sleep(.5)
    raise AssertionError('Current authorized hit missing after 120 seconds')


def wait_versions(collections, product, deleted=False):
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        states = [points(collection, product) for collection in collections]
        if all(not state if deleted else len(state) == 1 and
               state[0]['payload']['aggregate_version'] == product['version'] for state in states):
            return states
        time.sleep(.5)
    raise AssertionError('Retained generations did not converge within 120 seconds')


started = time.monotonic()
report = {'checked_at': datetime.datetime.now(datetime.timezone.utc).isoformat(),
          'scope': 'Owned synthetic products; actual pinned warm BGE template rebuild; functional smoke, no SLA/load claim',
          'status': 'failed'}
products = []
try:
    initial = cli('generation-status')
    assert not initial['control']['gated'], 'Generation control is gated'
    if sum(g['lifecycle'] != 'pruned' for g in initial['generations']) >= 2:
        raise RuntimeError('Lifecycle smoke needs one free generation slot; explicitly select/prune a retired generation before running')
    old = initial['control']['active_id']
    old_descriptor = next(g for g in initial['generations'] if g['id'] == old)
    report['starting_generation'] = old_descriptor
    report['rollback_destination'] = old
    old_collection = next(g['collection'] for g in initial['generations'] if g['id'] == old)
    for n in range(2):
        product = source('POST', '/products', {'sku': 'GEN-' + uuid.uuid4().hex[:16],
            'name': 'Monitor profesional generaciones USB C ' + str(n), 'description': query,
            'price': 79.90, 'stock': 3})
        products.append(product)
        wait_hit(product)
    rebuild = cli('rebuild', '--template', 'v3', '--wait-seconds', '600')
    candidate = rebuild['target_id']
    status = cli('generation-status')
    descriptor = next(g for g in status['generations'] if g['id'] == candidate)
    assert descriptor['template_revision'] == 'v3' and descriptor['dimensions'] == 1024
    collections = [old_collection, descriptor['collection']]
    states = wait_versions(collections, products[0])
    assert states[0][0]['id'] != states[1][0]['id']
    assert states[0][0]['payload']['template_revision'] == old_descriptor['template_revision']
    assert states[1][0]['payload']['template_revision'] == 'v3'
    assert states[0][0]['payload']['model_revision'] == states[1][0]['payload']['model_revision']
    cli('activate', '--target', candidate)
    wait_hit(products[0])
    current = products[0]
    products[0] = source('PUT', '/products/' + current['id'], {'version': current['version'],
        'sku': current['sku'], 'name': current['name'], 'description': query + ' actualizado',
        'price': 84.90, 'stock': 4})
    wait_versions(collections, products[0]); wait_hit(products[0])
    doomed = products[-1]
    source('DELETE', '/products/' + doomed['id'] + '?version=' + str(doomed['version']))
    products.pop()
    wait_versions(collections, doomed, deleted=True)
    cli('rollback', '--target', old)
    wait_hit(products[0])
    wait_versions(collections, doomed, deleted=True)
    cli('prune', '--target', candidate)
    report.update({'status': 'passed', 'generation': candidate, 'retained_update_delete': True,
                   'rollback_current_authorized_hit': True, 'distinct_generation_point_ids': True})
except Exception as error:
    report['failure_type'] = type(error).__name__
    raise
finally:
    cleanup = []
    for product in products:
        try:
            current = source('GET', '/products/' + product['id'])
            source('DELETE', '/products/' + product['id'] + '?version=' + str(current['version']))
            cleanup.append(True)
        except urllib.error.HTTPError as error:
            cleanup.append(error.code == 404)
        except Exception:
            cleanup.append(False)
    report['owned_cleanup'] = cleanup
    report['elapsed_seconds'] = round(time.monotonic() - started, 3)
    path = Path('.local/phase4-evidence/real-model-generations-' + str(uuid.uuid4()) + '.json')
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(report, indent=2) + '\n')
    print(json.dumps({'evidence': str(path), **report}, indent=2))

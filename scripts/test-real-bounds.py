#!/usr/bin/env python3
"""Disposable actual-BGE bounds acceptance. Never creates orders in the live installation.

Uses only legacy-to-ai's existing model volume, mounted read-only while cloning.
No download, automatic pruning or global Docker cleanup. Evidence survives teardown.
"""
import datetime
from decimal import Decimal
import hashlib
import json
import math
import os
import re
from pathlib import Path
import secrets
import subprocess
import tempfile
import time
import urllib.request
import uuid

ROOT = Path(__file__).resolve().parents[1]
MODEL = 'bge-m3:567m'
DIGEST = '7907646426070047a77226ac3e684fbbe8410524f7b4a74d02837e43f2146bab'


def fragment(value, limit):
    return value if len(value) <= limit else value[:limit] + ' [shortened]'


def document(p, variant):
    """Independent specification renderer: compared to applied SQL/Qdrant hashes."""
    result = f"Entity: {p['aggregate_type']}\nID: {p['aggregate_id']}\nVersion: {p['aggregate_version']}"
    facts = p['facts']
    if facts['product']:
        product = facts['product']
        result += f"\nPrice EUR: {product['price']:.2f}\nStock: {product['stock']}"
        if variant == 2:
            return result + '\nName, SKU and description omitted; full details in source.'
        for field, label, limits in [('name', 'Name', (200, 40)), ('sku', 'SKU', (80, 20)),
                                      ('description', 'Description', (3000, 400))]:
            result += '\n' + label + ': ' + fragment(product[field], limits[variant])
    else:
        order = facts['order']
        represented = min(len(order['lines']), (40, 8, 0)[variant])
        result += (f"\nStatus: {order['status']}\nTotal EUR: {order['total']:.2f}"
                   f"\nTotal lines: {len(order['lines'])}"
                   f"\nTotal quantity: {sum(line['quantity'] for line in order['lines'])}"
                   f"\nRepresented lines: {represented}\nOmitted lines: {len(order['lines']) - represented}")
        for line in order['lines'][:represented]:
            result += f"\n{line['quantity']} x {fragment(line['name'], 120 if variant == 0 else 40)} (EUR {line['unitPrice']:.2f})"
        result += '\nFull purchase details in source.'
    return result


def blocked_rollback(request_id, status, target):
    """A CLI deadline is not proof: resolve the exact durable operation and its validation."""
    uuid.UUID(request_id)
    matches = [operation for operation in status['operations'] if operation['id'] == request_id]
    assert len(matches) == 1, 'Exact rollback operation missing from authoritative status'
    operation = matches[0]
    assert operation['kind'] == 'rollback' and operation['target_id'] == target, 'Rollback request identity mismatch'
    assert operation['phase'] in ('validating', 'failed'), 'Rollback did not remain blocked in validation'
    assert operation.get('run_id'), 'Rollback did not enter physical validation'
    return operation


def main():
    os.chdir(ROOT)
    run_id = uuid.uuid4().hex
    project = 'legacy-ai-bounds-' + run_id
    evidence = ROOT / '.local/phase4-evidence' / ('bounds-' + run_id)
    evidence.mkdir(parents=True, mode=0o700)
    report = {'status': 'failed', 'project': project,
              'checked_at': datetime.datetime.now(datetime.timezone.utc).isoformat(),
              'scope': 'Isolated functional acceptance only; no load/recall/latency claim', 'cases': []}
    env = {k: v for k, v in os.environ.items() if k in ('PATH', 'HOME', 'DOCKER_HOST', 'DOCKER_CONTEXT', 'XDG_RUNTIME_DIR')}
    owned_volume = project + '_ollama-models'
    clone_name = project + '-cache-clone'
    compose = []
    volume_created = False

    def run(args, data=None, check=True):
        result = subprocess.run(args, input=data, capture_output=True, text=True, env=env)
        if check and result.returncode:
            # Tool output is retained privately; commands never contain credential values.
            (evidence / 'last-command-error.log').write_text(result.stdout + result.stderr)
            raise RuntimeError('Command failed: ' + ' '.join(args[:5]) + '; see private evidence log')
        return result

    def dc(*args, data=None, check=True):
        return run(compose + list(args), data, check)

    def cli(kind, *args, check=True):
        result = dc('run', '--rm', '--no-deps', '--entrypoint', 'python', 'maintenance',
                    '/generations.py', kind, *args, check=False)
        entries = [json.loads(line) for line in result.stdout.splitlines() if line.startswith('{')]
        report.setdefault('operations', []).append({'kind': kind, 'exit': result.returncode, 'results': entries,
                                                   'diagnostic': result.stderr[-2000:]})
        if check and result.returncode:
            raise RuntimeError('Generation CLI failed: ' + kind)
        return entries[-1] if entries else None

    def internal(service, path, body=None, key=None, allow_error=False):
        header = '' if key is None else ' -H "' + ('api-key: $QDRANT_API_KEY' if key == 'qdrant' else 'Authorization: Bearer $INDEX_SERVICE_TOKEN') + '"'
        command = ('curl --max-time 180 --silent --show-error' if allow_error else 'curl --max-time 180 --fail --silent --show-error') + header
        if body is not None:
            command += ' -H "Content-Type: application/json" --data-binary @-'
        command += ' "http://' + service + path + '"'
        if allow_error:
            command += " -w '\\n%{http_code}'"
        result = dc('exec', '-T', 'search', 'sh', '-c', command,
                    data=json.dumps(body) if body is not None else None)
        if allow_error:
            body, code = result.stdout.rsplit('\n', 1)
            return int(code), json.loads(body, parse_float=Decimal)
        return json.loads(result.stdout, parse_float=Decimal)

    try:
        live = json.loads(run(['docker', 'volume', 'inspect', 'legacy-to-ai_ollama-models']).stdout)[0]
        assert live.get('Labels', {}).get('com.docker.compose.project') == 'legacy-to-ai', 'Unexpected cache owner'
        report['model_cache_source'] = live['Name']
        # JSON Compose override is valid YAML; absolute paths avoid temporary-directory resolution.
        with tempfile.TemporaryDirectory(prefix=project + '-') as private:
            private = Path(private)
            credentials = private / 'credentials'
            credentials.mkdir(mode=0o700)
            secret_file = private / '.env'
            keys = ['DATABASE_PASSWORD', 'MIGRATION_PASSWORD', 'APP_DATABASE_PASSWORD', 'CDC_PASSWORD',
                    'INDEX_MIGRATION_PASSWORD', 'INDEX_DATABASE_PASSWORD', 'INDEX_SERVICE_TOKEN', 'INDEX_ADMIN_TOKEN', 'QDRANT_API_KEY']
            secret_file.write_text('\n'.join(k + '=' + secrets.token_hex(32) for k in keys) +
                                   '\nAPP_IMAGE=' + project + '-app:local\nSEARCH_IMAGE=' + project + '-search:local\n')
            secret_file.chmod(0o600)
            # Missing cache/model fails instead of executing /api/pull.
            initializer = private / 'cache-only.py'
            initializer.write_text('''import json, math, urllib.request
with urllib.request.urlopen("http://ollama:11434/api/tags", timeout=15) as r:
 models=json.load(r)["models"]
assert any(m["name"] == "bge-m3:567m" and m["digest"].removeprefix("sha256:") == "''' + DIGEST + '''" for m in models), "Pinned cached model missing; downloads prohibited"
request=urllib.request.Request("http://ollama:11434/api/embed", data=json.dumps({"model":"bge-m3:567m", "input":"Verificación del modelo local", "keep_alive":-1, "truncate":False, "options":{"num_ctx":8192}}).encode(), headers={"Content-Type":"application/json"})
with urllib.request.urlopen(request, timeout=180) as r:
 result=json.load(r)
vector=result.get("embeddings", [[]])[0]
assert len(vector)==1024 and all(math.isfinite(v) for v in vector), "Invalid cached model embedding"
print("Pinned cached model and real1024-dimensional embedding verified; no download; tokens=" + str(result.get("prompt_eval_count")))
''')
            initializer.chmod(0o644)
            override = private / 'override.json'
            override.write_text(json.dumps({'services': {
                'app': {'ports': ['127.0.0.1::8080']},
                'embedding-init': {'volumes': [str(initializer) + ':/initialize.py:ro']}
            }}))
            compose = ['docker', 'compose', '--project-name', project, '--project-directory', str(ROOT),
                       '--env-file', str(secret_file), '-f', str(ROOT / 'compose.yaml'),
                       '-f', str(ROOT / 'compose.search.yaml'), '-f', str(override), '--profile', 'search']
            config = json.loads(dc('config', '--format', 'json').stdout)
            image = config['services']['db']['image']
            report['images'] = {name: svc.get('image') for name, svc in config['services'].items()}
            run(['docker', 'volume', 'create', '--label', 'com.docker.compose.project=' + project,
                 '--label', 'com.docker.compose.volume=ollama-models', owned_volume])
            volume_created = True
            run(['docker', 'run', '--rm', '--name', clone_name, '--network', 'none', '--read-only',
                 '--mount', 'type=volume,src=' + live['Name'] + ',dst=/source,readonly',
                 '--mount', 'type=volume,src=' + owned_volume + ',dst=/destination',
                 '--entrypoint', 'sh', image, '-c', 'cp -a /source/. /destination/'])
            dc('up', '--build', '--wait', '--wait-timeout', '1800')
            container_ids = dc('ps', '-q').stdout.split()
            report['running_images'] = [json.loads(run(['docker', 'inspect', '--format', '{{json .}}', container]).stdout)['Image'] for container in container_ids]
            dc('run', '--rm', '--no-deps', 'connector-init')
            dc('run', '--rm', '--no-deps', '-T', '--user', str(os.getuid()) + ':' + str(os.getgid()),
               '-e', 'SPRING_PROFILES_ACTIVE=seed', '-v', str(credentials) + ':/credentials', 'app')
            accounts = json.loads((credentials / 'demo.json').read_text())['accounts']
            port = dc('port', 'app', '8080').stdout.strip()

            def source(method, path, body=None, account='a.admin'):
                request = urllib.request.Request('http://' + port + '/api/v1' + path, method=method,
                    headers={'Authorization': 'Bearer ' + accounts[account]['token'], 'Content-Type': 'application/json',
                             'Idempotency-Key': str(uuid.uuid4())},
                    data=json.dumps(body).encode() if body is not None else None)
                with urllib.request.urlopen(request, timeout=30) as response:
                    return json.load(response, parse_float=Decimal)

            seed_expected = {}
            for account in ('a.admin', 'b.admin'):
                for kind in ('product', 'customer'):
                    for entity in source('GET', '/' + kind + 's', account=account):
                        seed_expected[(kind, entity['id'])] = entity['version']
            assert len(seed_expected) == 4, 'Unexpected initial seeded inventory'
            seed_deadline = time.monotonic() + 300
            while True:
                rows = dc('exec', '-T', 'db', 'psql', '-U', 'legacy', '-d', 'legacy_index', '-At', '-c',
                    "SELECT COALESCE(json_agg(s),'[]'::json) FROM indexing.generation_state s WHERE generation_id=(SELECT active_id FROM indexing.generation_control)").stdout.strip()
                seed_states = json.loads(rows)
                indexed = {(row['aggregate_type'], row['aggregate_id']): row for row in seed_states}
                if any(row['status'] == 'quarantined' for row in seed_states) or time.monotonic() >= seed_deadline:
                    report['seed_drain_failure'] = seed_states
                    raise AssertionError('Initial seed projections did not drain before lifecycle test')
                if all(key in indexed and indexed[key]['applied_version'] == version and indexed[key]['status'] == 'applied'
                       for key, version in seed_expected.items()) and all(row['status'] == 'applied' for row in seed_states):
                    report['seed_applied_before_upgrade'] = len(seed_expected)
                    break
                time.sleep(2)
            initial = cli('generation-status')
            old = initial['control']['active_id']
            assert next(g for g in initial['generations'] if g['id'] == old)['template_revision'] == 'v1'
            cli('upgrade-v3')
            cli('upgrade-v3')  # Idempotent installation adoption.
            status = cli('generation-status')
            active = next(g for g in status['generations'] if g['id'] == status['control']['active_id'])
            assert active['template_revision'] == 'v3' and not status['control']['gated']
            report['active_generation'] = active
            # Exercise real retained-v3 reactivation while all source fixtures are legacy-compatible.
            cli('rollback', '--target', old)
            assert cli('generation-status')['control']['active_id'] == old
            cli('upgrade-v3')
            assert cli('generation-status')['control']['active_id'] == active['id']
            report['retained_v3_reactivation'] = 'passed'
            products = []
            for number in range(100):
                products.append(source('POST', '/products', {'sku': f'BOUNDS-{number}',
                    'name': str(number).zfill(3) + 'A' * 197, 'description': '', 'price': 1, 'stock': 2}))
            customer = source('POST', '/customers', {'name': 'Bounds synthetic', 'email': 'bounds@example.invalid'})
            order = source('POST', '/orders', {'customerId': customer['id'],
                'lines': [{'productId': p['id'], 'quantity': 1} for p in products]})
            readback = source('GET', '/orders/' + order['id'])
            assert len(readback['lines']) == 100 and Decimal(str(readback['total'])) == Decimal('100.00')
            expected_names = {p['id']: p['name'] for p in products}
            assert all(line['productName'] == expected_names[line['productId']] and line['quantity'] == 1
                       and Decimal(str(line['unitPrice'])) == Decimal('1.00') for line in readback['lines'])
            report['full_rest_order'] = {'id': order['id'], 'lines': 100, 'total': '100.00', 'snapshots_unchanged': True}
            fixtures = [('maximum_order', 'order', order)]
            # BMP Unicode is one UTF-16 unit; field lengths stay within source validation.
            for name, char in [('maximum_product', 'Z'), ('unicode_boundary', '\u9fff'),
                               ('normalization_dense', '\ufdfa')]:
                p = source('POST', '/products', {'sku': name.ljust(80, 'X'), 'name': char * 200,
                    'description': char * 4000, 'price': 999999999999.99, 'stock': 1000000})
                fixtures.append((name, 'product', p))
            for name, kind, entity in fixtures:
                deadline = time.monotonic() + 900
                while True:
                    states = dc('exec', '-T', 'db', 'psql', '-U', 'legacy', '-d', 'legacy_index', '-At', '-c',
                        "SELECT row_to_json(s) FROM indexing.generation_state s WHERE generation_id='" + active['id'] +
                        "' AND aggregate_id='" + entity['id'] + "'").stdout.strip()
                    state = json.loads(states) if states else None
                    if state and state['status'] == 'quarantined':
                        raise AssertionError('Legitimate v3 fixture quarantined: ' + json.dumps(state))
                    if state and state['status'] == 'applied' and state['applied_version'] == entity['version']:
                        break
                    if time.monotonic() >= deadline:
                        raise AssertionError('v3 fixture remains pending: ' + str(state))
                    time.sleep(2)
                projection = internal('app:8080', '/internal/v1/projections/' + state['tenant_id'] + '/' + kind + '/' + entity['id'], key='source')
                points = internal('qdrant:6333', '/collections/' + active['collection'] + '/points/scroll',
                    {'with_payload': True, 'with_vector': True, 'filter': {'must': [
                        {'key': 'aggregate_id', 'match': {'value': entity['id']}}]}}, key='qdrant')['result']['points']
                assert len(points) == 1
                point = points[0]
                variant = state['document_variant']
                assert variant in (0, 1, 2) and point['payload']['document_variant'] == variant
                content = document(projection, variant)
                digest = hashlib.sha256(content.encode()).hexdigest()
                assert state['content_hash'] == point['payload']['content_hash'] == digest
                assert point['payload']['aggregate_version'] == entity['version']
                assert point['payload']['template_revision'] == 'v3'
                assert len(point['vector']) == 1024 and all(math.isfinite(v) for v in point['vector'])
                rejected = []
                rejection_details = []
                for prefix in range(variant):
                    rejection = internal('ollama:11434', '/api/embed', {'model': MODEL,
                        'input': document(projection, prefix), 'truncate': False, 'options': {'num_ctx': 8192}}, allow_error=True)
                    assert rejection == (400, {'error': 'the input length exceeds the context length'}), 'Unexpected ladder rejection'
                    rejected.append(prefix)
                    rejected_content = document(projection, prefix)
                    (evidence / (name + '-rejected-' + str(prefix) + '-input.txt')).write_text(rejected_content)
                    rejection_details.append({'variant': prefix, 'http_status': rejection[0],
                        'error': rejection[1]['error'], 'characters': len(rejected_content),
                        'content_hash': hashlib.sha256(rejected_content.encode()).hexdigest()})
                if name == 'normalization_dense':
                    assert variant > 0 and 0 in rejected, 'Dense fixture must prove actual context rejection and fallback'
                embedded = internal('ollama:11434', '/api/embed', {'model': MODEL, 'input': content,
                    'truncate': False, 'options': {'num_ctx': 8192}})
                assert len(embedded['embeddings']) == 1 and len(embedded['embeddings'][0]) == 1024
                assert embedded['prompt_eval_count'] > 0
                expected_vector = embedded['embeddings'][0]
                dot = sum(float(a) * float(b) for a, b in zip(point['vector'], expected_vector))
                norm = math.sqrt(sum(float(a)**2 for a in point['vector']) * sum(float(a)**2 for a in expected_vector))
                assert norm > 0 and dot / norm > .999, 'Stored vector differs from selected exact input'
                (evidence / (name + '-input.txt')).write_text(content)
                report['cases'].append({'name': name, 'id': entity['id'], 'version': entity['version'],
                    'variant': variant, 'content_hash': digest, 'characters': len(content),
                    'actual_tokens': embedded['prompt_eval_count'], 'rejected_variants': rejected,
                    'rejection_details': rejection_details, 'truncate': False})
            # Cross-partition CDC admission can lag the three individually inspected fixtures.
            # Require every known mutation's version, not merely an empty current pending set.
            expected = {('product', p['id']): 2 for p in products}
            expected[('customer', customer['id'])] = 1
            expected.update({(kind, entity['id']): entity['version'] for _, kind, entity in fixtures})
            deadline = time.monotonic() + 900
            while True:
                rows = dc('exec', '-T', 'db', 'psql', '-U', 'legacy', '-d', 'legacy_index', '-At', '-c',
                    "SELECT COALESCE(json_agg(s),'[]'::json) FROM indexing.generation_state s WHERE generation_id='" +
                    active['id'] + "'").stdout.strip()
                states = json.loads(rows)
                indexed = {(s['aggregate_type'], s['aggregate_id']): s for s in states}
                quarantined = [s for s in states if s['status'] == 'quarantined']
                missing = [{'type': kind, 'id': identity, 'version': version} for (kind, identity), version in expected.items()
                           if (kind, identity) not in indexed or indexed[(kind, identity)]['applied_version'] != version
                           or indexed[(kind, identity)]['status'] != 'applied']
                pending = [s for s in states if s['status'] != 'applied']
                if quarantined or time.monotonic() >= deadline:
                    report['active_drain_failure'] = {'missing_or_unapplied': missing, 'pending_or_quarantined': pending}
                    raise AssertionError('Active v3 did not apply all expected source versions; see drain evidence')
                if not missing and not pending:
                    assert indexed[('customer', customer['id'])]['deleted'], 'Customer must be a non-embedded marker'
                    report['active_drain'] = {'expected_entities': len(expected), 'base_products_applied_version_2': 100,
                                              'customer_marker_applied_version_1': True, 'pending': 0, 'quarantined': 0}
                    break
                time.sleep(2)
            # Active generation only: retained v1 cannot represent this legitimate long order.
            status = cli('generation-status')
            bad = [w for w in status['work'] if w['generation_id'] == active['id'] and w['status'] != 'applied']
            assert not bad, 'Active v3 has pending/quarantined work: ' + json.dumps(bad)
            rollback_id = str(uuid.uuid4())
            cli('rollback', '--target', old, '--request-id', rollback_id, '--wait-seconds', '120', check=False)
            after = cli('generation-status')
            assert after['control']['active_id'] == active['id'], 'Unsafe legacy rollback succeeded'
            rollback = blocked_rollback(rollback_id, after, old)
            legacy_row = dc('exec', '-T', 'db', 'psql', '-U', 'legacy', '-d', 'legacy_index', '-At', '-c',
                "SELECT row_to_json(s) FROM indexing.generation_state s WHERE generation_id='" + old +
                "' AND aggregate_id='" + order['id'] + "'").stdout.strip()
            legacy_state = json.loads(legacy_row)
            assert legacy_state['status'] == 'quarantined' and legacy_state['last_error'] == 'invalid_projection'
            assert legacy_state['applied_version'] < order['version']
            report['legacy_rollback_block'] = {'operation': rollback, 'unsupported_order_state': legacy_state,
                'reason': 'Retained legacy generation quarantines the valid maximum order; validation cannot drain'}
            report['model'] = internal('ollama:11434', '/api/tags')
            assert any(m['name'] == MODEL and m['digest'].removeprefix('sha256:') == DIGEST for m in report['model']['models'])
            model_container = dc('ps', '-q', 'ollama').stdout.strip()
            model_info = json.loads(run(['docker', 'inspect', model_container]).stdout)[0]
            model_logs = run(['docker', 'logs', '--timestamps', model_container])
            starts = [line for line in (model_logs.stdout + model_logs.stderr).splitlines()
                      if 'starting llama-server' in line or 'starting runner' in line]
            (evidence / 'model-runner-starts.log').write_text('\n'.join(starts) + '\n')
            contexts = []
            for line in starts:
                match = re.search(r'(?:-c|--ctx-size)\s+(\d+)', line)
                assert match, 'Runner startup omitted explicit context size'
                contexts.append(int(match.group(1)))
            report['model_runtime'] = {'runner_starts': len(starts), 'context_sizes': contexts,
                'context_switches': sum(a != b for a, b in zip(contexts, contexts[1:])),
                'container_restarts': model_info['RestartCount'], 'oom_killed': model_info['State']['OOMKilled'],
                'container_started_at': model_info['State']['StartedAt']}
            assert contexts and set(contexts) == {8192}, 'Embedding runner context differs from8192 contract'
            assert not model_info['State']['OOMKilled'] and model_info['RestartCount'] == 0
            report['status'] = 'passed'
            # Capture logs before destroying only this uniquely named project.
            (evidence / 'services.log').write_text(dc('logs', '--no-color', check=False).stdout)
            dc('down', '--volumes', '--remove-orphans')
            compose = []
            volume_created = False
    except BaseException as error:
        report['failure'] = type(error).__name__ + ': ' + str(error)
        raise
    finally:
        # Config/private credentials must still exist for failure cleanup: see wrapper below.
        cleanup_errors = []
        if compose:
            # Compose files may have been removed by TemporaryDirectory; use exact ownership labels.
            containers = run(['docker', 'ps', '-aq', '--filter', 'label=com.docker.compose.project=' + project], check=False).stdout.split()
            if containers:
                logs = [run(['docker', 'logs', c], check=False) for c in containers]
                (evidence / 'services-failure.log').write_text('\n'.join(r.stdout + r.stderr for r in logs))
                result = run(['docker', 'rm', '-f', *containers], check=False)
                if result.returncode:
                    cleanup_errors.append('Owned container cleanup failed')
            networks = run(['docker', 'network', 'ls', '-q', '--filter', 'label=com.docker.compose.project=' + project], check=False).stdout.split()
            if networks:
                result = run(['docker', 'network', 'rm', *networks], check=False)
                if result.returncode:
                    cleanup_errors.append('Owned network cleanup failed')
            volumes = run(['docker', 'volume', 'ls', '-q', '--filter', 'label=com.docker.compose.project=' + project], check=False).stdout.split()
            if volumes:
                result = run(['docker', 'volume', 'rm', *volumes], check=False)
                if result.returncode:
                    cleanup_errors.append('Owned volume cleanup failed')
            volume_created = False
        if volume_created:
            result = run(['docker', 'volume', 'rm', owned_volume], check=False)
            if result.returncode:
                cleanup_errors.append('Owned model cache cleanup failed')
        report['cleanup_errors'] = cleanup_errors
        if cleanup_errors:
            report['status'] = 'failed'
        (evidence / 'report.json').write_text(json.dumps(report, indent=2, default=str) + '\n')
        print(json.dumps({'evidence': str(evidence / 'report.json'), 'status': report['status']}))
        if cleanup_errors:
            raise RuntimeError('; '.join(cleanup_errors))


if __name__ == '__main__':
    main()

"""Resolve the actual active descriptor for host-side physical smoke checks."""
import json
import re
import subprocess


def active_generation():
    result = subprocess.run(['bash', 'scripts/local.sh', 'run', '--rm', '--no-deps',
        '--entrypoint', 'python', 'maintenance', '/generations.py', 'generation-status'],
        capture_output=True, text=True, check=True)
    status = json.loads(result.stdout.strip().splitlines()[-1])
    if status['control'].get('gated'):
        raise RuntimeError('Generation control is gated')
    active = next(g for g in status['generations'] if g['id'] == status['control']['active_id'])
    if not re.fullmatch(r'legacy_[a-zA-Z0-9_]+', active['collection']):
        raise RuntimeError('Invalid managed collection identity')
    return active

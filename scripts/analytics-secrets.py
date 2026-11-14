#!/usr/bin/env python3
"""Prepare service-scoped native Docker credentials without exposing host cloud config."""
import json
import os
from pathlib import Path


def prepare(env_file=".env.local", output=".local/analytics-secrets"):
    values = dict(line.split('=', 1) for line in Path(env_file).read_text().splitlines() if '=' in line)
    directory = Path(output)
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    if directory.is_symlink():
        raise SystemExit('Refusing a symlink for analytics credentials')
    directory.chmod(0o700)
    data = {
        'root.json': {'POLARIS': {'client-id': 'root', 'client-secret': values['POLARIS_ROOT_SECRET']}},
        's3.json': {'identities': [
            {'name': name, 'credentials': [{'accessKey': 'legacy-' + name,
                'secretKey': values['S3_' + name.upper() + '_SECRET']}],
             'actions': ['Read:warehouse', 'List:warehouse'] + ([] if name == 'reader' else ['Write:warehouse'])}
            for name in ('publisher', 'reader', 'catalog')]},
    }
    for name in ('publisher', 'reader'):
        path = directory / (name + '.json')
        if path.is_symlink():
            raise SystemExit('Refusing a symlink for analytics credentials')
        existing = json.loads(path.read_text()) if path.exists() else {}
        data[name + '.json'] = {'client_id': existing.get('client_id'),
            'client_secret': values['POLARIS_' + name.upper() + '_SECRET'],
            's3_key': 'legacy-' + name, 's3_secret': values['S3_' + name.upper() + '_SECRET']}
    for name, value in data.items():
        path = directory / name
        if path.is_symlink():
            raise SystemExit('Refusing a symlink for analytics credentials')
        content = json.dumps(value, sort_keys=True) + '\n'
        if not path.exists() or path.read_text() != content:
            with path.open('w') as stream:
                stream.write(content)
                stream.flush()
                os.fsync(stream.fileno())
        # Parent is private; individual files are readable through scoped read-only binds.
        path.chmod(0o644)


if __name__ == '__main__':
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument('--env-file', default='.env.local')
    parser.add_argument('--directory', default='.local/analytics-secrets')
    args = parser.parse_args()
    prepare(args.env_file, args.directory)

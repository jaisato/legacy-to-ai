"""Idempotent administrative bootstrap; runtime principals never receive root credentials."""
import json
import os
from pathlib import Path

import requests

BASE = 'http://polaris:8181'
CATALOG = 'legacy'


def token(client_id, secret):
    response = requests.post(BASE + '/api/catalog/v1/oauth/tokens', data={
        'grant_type': 'client_credentials', 'client_id': client_id, 'client_secret': secret,
        'scope': 'PRINCIPAL_ROLE:ALL'}, timeout=15)
    if response.status_code != 200:
        return None
    return response.json()['access_token']


def initialize():
    directory = Path('/credentials')
    root = json.loads((directory / 'root.json').read_text())['POLARIS']
    access = token(root['client-id'], root['client-secret'])
    if not access:
        raise RuntimeError('Catalog bootstrap authentication failed')
    session = requests.Session()
    session.headers['Authorization'] = 'Bearer ' + access

    def api(method, path, body=None, allowed=(200, 201, 204)):
        response = session.request(method, BASE + '/api/management/v1' + path, json=body, timeout=20)
        if response.status_code not in allowed:
            raise RuntimeError('Catalog setup operation failed with HTTP ' + str(response.status_code))
        return response.json() if response.content else None

    found = api('GET', '/catalogs')
    if not any(c['name'] == CATALOG for c in found['catalogs']):
        api('POST', '/catalogs', {'catalog': {'name': CATALOG, 'type': 'INTERNAL',
            'properties': {'default-base-location': 's3://warehouse/legacy'},
            'storageConfigInfo': {'storageType': 'S3', 'allowedLocations': ['s3://warehouse/legacy'],
                'endpoint': 'http://s3:8333', 'region': 'us-east-1',
                'pathStyleAccess': True, 'stsUnavailable': True}}})
    for name in ('publisher', 'reader'):
        path = directory / (name + '.json')
        credentials = json.loads(path.read_text())
        principals = api('GET', '/principals')['principals']
        principal = next((p for p in principals if p['name'] == name), None)
        if principal is None:
            principal = api('POST', '/principals', {'principal': {'name': name}})['principal']
        client_id = principal['clientId']
        if not token(client_id, credentials['client_secret']):
            api('POST', '/principals/' + name + '/reset', {'clientId': client_id,
                'clientSecret': credentials['client_secret']})
        if credentials['client_id'] != client_id:
            credentials['client_id'] = client_id
            with path.open('w') as stream:
                json.dump(credentials, stream, sort_keys=True)
                stream.write('\n'); stream.flush(); os.fsync(stream.fileno())
        roles = api('GET', '/principal-roles')['roles']
        if not any(role['name'] == name for role in roles):
            api('POST', '/principal-roles', {'principalRole': {'name': name}})
        roles = api('GET', '/catalogs/' + CATALOG + '/catalog-roles')['roles']
        if not any(role['name'] == name for role in roles):
            api('POST', '/catalogs/' + CATALOG + '/catalog-roles', {'catalogRole': {'name': name}})
        privileges = ['CATALOG_READ_PROPERTIES', 'NAMESPACE_LIST', 'NAMESPACE_READ_PROPERTIES',
                      'TABLE_LIST', 'TABLE_READ_PROPERTIES', 'TABLE_READ_DATA']
        if name == 'publisher':
            privileges += ['NAMESPACE_CREATE', 'TABLE_CREATE', 'TABLE_ADD_SNAPSHOT', 'TABLE_SET_SNAPSHOT_REF']
        for privilege in privileges:
            api('PUT', '/catalogs/' + CATALOG + '/catalog-roles/' + name + '/grants',
                {'grant': {'type': 'catalog', 'privilege': privilege}})
        api('PUT', '/principal-roles/' + name + '/catalog-roles/' + CATALOG,
            {'catalogRole': {'name': name}})
        api('PUT', '/principals/' + name + '/principal-roles', {'principalRole': {'name': name}})
    print('Catalog and scoped publisher/reader credentials ready', flush=True)


if __name__ == '__main__':
    initialize()

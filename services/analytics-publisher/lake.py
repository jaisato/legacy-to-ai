"""Bounded REST/S3 clients with explicit service credentials and a fixed analytical schema."""
import json
import os
from pathlib import Path

import pyarrow as pa
import requests
from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import BooleanType, DecimalType, LongType, NestedField, StringType, TimestamptzType

IDENTIFIER = ('commerce', 'events')
FIELDS = [('event_id', StringType(), False), ('event_hash', StringType(), False),
          ('tenant_id', StringType(), False), ('aggregate_type', StringType(), False),
          ('aggregate_id', StringType(), False), ('aggregate_version', LongType(), False),
          ('event_type', StringType(), False), ('schema_version', LongType(), False),
          ('occurred_at', TimestamptzType(), False), ('received_at', TimestamptzType(), False),
          ('baseline_id', StringType(), True), ('snapshot_available', BooleanType(), False),
          ('facts_hash', StringType(), True), ('deleted', BooleanType(), True),
          ('currency', StringType(), True), ('amount', DecimalType(16, 2), True),
          ('stock', LongType(), True), ('status', StringType(), True),
          ('line_count', LongType(), True), ('total_quantity', LongType(), True)]
SCHEMA = Schema(*(NestedField(i, name, kind, required=not nullable)
                  for i, (name, kind, nullable) in enumerate(FIELDS, 1)))


class TimeoutAdapter(requests.adapters.HTTPAdapter):
    def send(self, request, **kwargs):
        kwargs['timeout'] = (3, 20)
        return super().send(request, **kwargs)


class BoundedCatalog(RestCatalog):
    def _create_session(self):
        session = super()._create_session()
        session.headers.pop('X-Iceberg-Access-Delegation', None)
        session.mount('http://', TimeoutAdapter(max_retries=0))
        session.mount('https://', TimeoutAdapter(max_retries=0))
        return session


def credentials(role='publisher'):
    value = json.loads(Path(os.environ.get('LAKE_CREDENTIALS', '/credentials/' + role + '.json')).read_text())
    if not all(isinstance(value.get(k), str) and value[k] for k in ('client_id', 'client_secret', 's3_key', 's3_secret')):
        raise RuntimeError('Service credentials are incomplete')
    return value


def access_token(secret):
    response = requests.post('http://polaris:8181/api/catalog/v1/oauth/tokens',
        data={'grant_type': 'client_credentials', 'client_id': secret['client_id'],
              'client_secret': secret['client_secret'], 'scope': 'PRINCIPAL_ROLE:ALL'}, timeout=(3, 15))
    if response.status_code != 200:
        raise RuntimeError('Catalog authentication unavailable')
    return response.json()['access_token']


def catalog(cls=BoundedCatalog, role='publisher', **kwargs):
    secret = credentials(role)
    return cls('legacy', uri='http://polaris:8181/api/catalog', warehouse='legacy',
        token=access_token(secret), **{'py-io-impl': 'pyiceberg.io.pyarrow.PyArrowFileIO',
        's3.endpoint': 'http://s3:8333', 's3.access-key-id': secret['s3_key'],
        's3.secret-access-key': secret['s3_secret'], 's3.region': 'us-east-1',
        's3.connect-timeout': '3', 's3.request-timeout': '20'}, **kwargs)


def ensure_table():
    client = catalog()
    client.create_namespace_if_not_exists(IDENTIFIER[0])
    if not client.table_exists(IDENTIFIER):
        client.create_table(IDENTIFIER, SCHEMA, properties={
            'format-version': '2', 'commit.retry.num-retries': '0',
            'write.target-file-size-bytes': '16777216'})
    table = client.load_table(IDENTIFIER)
    if table.schema() != SCHEMA or table.properties.get('commit.retry.num-retries') != '0':
        raise RuntimeError('Unexpected analytical table schema or retry policy')
    return table


def arrow_table(rows):
    types = {StringType: pa.string(), LongType: pa.int64(), BooleanType: pa.bool_(),
             TimestamptzType: pa.timestamp('us', tz='UTC'), DecimalType: pa.decimal128(16, 2)}
    schema = pa.schema([pa.field(name, types[type(kind)], nullable=nullable) for name, kind, nullable in FIELDS])
    values = []
    for row in rows:
        value = dict(row)
        for field in ('event_id', 'tenant_id', 'aggregate_id', 'baseline_id'):
            if value[field] is not None:
                value[field] = str(value[field])
        values.append(value)
    return pa.Table.from_pylist(values, schema=schema)


if __name__ == '__main__':
    table = ensure_table()
    print(json.dumps({'table': '.'.join(IDENTIFIER), 'table_uuid': str(table.metadata.table_uuid)}))

"""Independent Iceberg reads: REST only discovers metadata, DuckDB reads the files."""
import json
from urllib.parse import quote
import duckdb
import requests
from lake import IDENTIFIER, access_token, credentials


def literal(value):
    return "'" + value.replace("'", "''") + "'"


def connection(identifier=IDENTIFIER):
    secret = credentials('reader')
    session = requests.Session()
    session.headers['Authorization'] = 'Bearer ' + access_token(secret)
    base = 'http://polaris:8181/api/catalog/v1/'
    response = session.get(base + 'config', params={'warehouse': 'legacy'}, timeout=(3, 15))
    if response.status_code != 200:
        raise RuntimeError('Catalog discovery unavailable')
    config = response.json()
    prefix = {**config.get('defaults', {}), **config.get('overrides', {})}.get('prefix', 'legacy')
    response = session.get(base + quote(prefix, safe='') + '/namespaces/' + quote('\x1f'.join(identifier[:-1]), safe='')
        + '/tables/' + quote(identifier[-1], safe=''), timeout=(3, 15))
    if response.status_code != 200:
        raise RuntimeError('Analytical metadata unavailable')
    location = response.json()['metadata-location']
    if not location.startswith('s3://warehouse/legacy/') or not location.endswith('.metadata.json'):
        raise RuntimeError('Unexpected analytical metadata location')
    db = duckdb.connect(config={'memory_limit': '512MB', 'threads': '2'})
    try:
        db.execute("SET extension_directory='/opt/duckdb-extensions'")
        db.execute('SET autoinstall_known_extensions=false')
        db.execute('LOAD httpfs'); db.execute('LOAD avro'); db.execute('LOAD iceberg')
        db.execute('SET autoload_known_extensions=false')
        db.execute('SET http_timeout=20'); db.execute('SET http_retries=1')
        db.execute("CREATE SECRET lake (TYPE S3, KEY_ID " + literal(secret['s3_key'])
            + ', SECRET ' + literal(secret['s3_secret'])
            + ", REGION 'us-east-1', ENDPOINT 's3:8333', URL_STYLE 'path', USE_SSL false)")
        db.execute('CREATE VIEW events AS SELECT * FROM iceberg_scan(' + literal(location) + ')')
        db.execute('''CREATE VIEW latest_state AS SELECT * EXCLUDE(rank) FROM
            (SELECT *,row_number() OVER(PARTITION BY tenant_id,aggregate_type,aggregate_id
                ORDER BY aggregate_version DESC,snapshot_available DESC,event_id DESC) rank FROM events)
            WHERE rank=1''')
        db.execute('CREATE VIEW current_state AS SELECT * FROM latest_state WHERE snapshot_available')
        return db, location
    except Exception:
        db.close()
        raise RuntimeError('Independent Iceberg query failed') from None


def summary(db, baseline_id=None):
    source = 'current_state' if baseline_id is None else 'events WHERE baseline_id=?'
    parameters = [] if baseline_id is None else [baseline_id]
    rows = db.execute('''SELECT tenant_id,aggregate_type,deleted,coalesce(status,'') status,
        count(*) entities,sum(amount)::VARCHAR amount,sum(stock)::BIGINT stock,
        sum(total_quantity)::BIGINT quantity FROM ''' + source + '''
        GROUP BY tenant_id,aggregate_type,deleted,status ORDER BY tenant_id,aggregate_type,deleted,status''', parameters).fetchall()
    fields = ('tenant_id','aggregate_type','deleted','status','entities','amount','stock','quantity')
    return [dict(zip(fields, row)) for row in rows]


if __name__ == '__main__':
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument('--baseline')
    args = parser.parse_args()
    try:
        db, location = connection()
        with db:
            print(json.dumps({'metadata_location': location, 'baseline_id': args.baseline,
                              'unavailable_current_aggregates': db.execute('SELECT count(*) FROM latest_state WHERE NOT snapshot_available').fetchone()[0],
                              'groups': summary(db, args.baseline)}, sort_keys=True))
    except Exception:
        raise SystemExit('Analytical query unavailable') from None

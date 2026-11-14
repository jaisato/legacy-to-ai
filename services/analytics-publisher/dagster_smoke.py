"""Fixture/smoke utility enabled only in the isolated integration service."""
import hashlib
import json
import os
import sys
import time
import uuid
import psycopg
from dagster import DagsterInstance, DagsterRunStatus, RunsFilter
import lake
import query

if os.environ.get('LAKE_INTEGRATION') != '1':
    raise SystemExit('Isolated integration environment required')
action, identity = sys.argv[1:]
event_id = uuid.UUID(identity)
if action == 'prepare':
    with psycopg.connect('',user='analytics_migrator',password=os.environ['TEST_MIGRATION_PASSWORD']) as db:
        db.execute('''INSERT INTO analytics.events(event_id,event_hash,tenant_id,aggregate_type,aggregate_id,
            aggregate_version,event_type,schema_version,occurred_at,snapshot_available,facts_hash,deleted)
            VALUES(%s,%s,%s,'customer',%s,1,'customer.created',2,clock_timestamp(),true,%s,false)
            ON CONFLICT DO NOTHING''',(event_id,hashlib.sha256(event_id.bytes).hexdigest(),event_id,event_id,
                hashlib.sha256(b'{"deleted":false}').hexdigest()))
    print(json.dumps({'prepared':identity}))
elif action == 'verify':
    deadline=time.monotonic()+120
    while time.monotonic()<deadline:
        try:
            db,location=query.connection()
            with db:
                count=db.execute('SELECT count(*) FROM events WHERE event_id=?',[identity]).fetchone()[0]
            with DagsterInstance.get() as instance:
                success=instance.get_runs(filters=RunsFilter(job_name='analytical_publication',statuses=[DagsterRunStatus.SUCCESS]),limit=1)
            if count==1 and success:
                table=lake.catalog().load_table(lake.IDENTIFIER)
                print(json.dumps({'event_id':identity,'count':count,'table_uuid':str(table.metadata.table_uuid),
                    'snapshot_id':table.current_snapshot().snapshot_id,'successful_run':success[0].run_id,
                    'metadata_location':location}),flush=True)
                break
        except Exception:
            pass
        time.sleep(2)
    else:
        raise SystemExit('Dagster publication/independent query did not converge within 120 seconds')
else:
    raise SystemExit('Unknown smoke action')

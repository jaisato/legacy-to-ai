"""Integration tests against the isolated PostgreSQL, Polaris and S3 services."""
import hashlib
import json
import multiprocessing
import os
import socket
import unittest
import uuid
from decimal import Decimal
from unittest.mock import patch

import boto3
import psycopg
import requests
from botocore.config import Config
from botocore.exceptions import ClientError
from pyiceberg.exceptions import CommitStateUnknownException

import lake
import publish
import query


def crash_after_committed_http(identity):
    lake.IDENTIFIER = identity
    publish.IDENTIFIER = identity
    original = requests.Session.post
    def crash(session, url, *args, **kwargs):
        response = original(session, url, *args, **kwargs)
        if '/tables/' in url and response.status_code == 200:
            os._exit(73)  # Actual process termination: no finally/cleanup/ledger acknowledgement.
        return response
    with patch.object(requests.Session, 'post', crash):
        publish.publish_once()


class PublicationTests(unittest.TestCase):
    def setUp(self):
        if os.environ.get('LAKE_INTEGRATION') != '1':
            self.skipTest('Requires isolated lake integration harness')
        self.owner = psycopg.connect('', user='analytics_migrator',
            password=os.environ['TEST_MIGRATION_PASSWORD'], autocommit=True)
        self.addCleanup(self.owner.close)
        self.owner.execute('TRUNCATE analytics.batch_items,analytics.batches,analytics.receipts,analytics.versions,analytics.events,analytics.origin')
        self.identity = ('tests', 't_' + uuid.uuid4().hex)
        self.patch_lake = patch.object(lake, 'IDENTIFIER', self.identity)
        self.patch_publish = patch.object(publish, 'IDENTIFIER', self.identity)
        self.patch_lake.start(); self.patch_publish.start()
        self.addCleanup(self.patch_lake.stop); self.addCleanup(self.patch_publish.stop)
        lake.ensure_table()
        self.tenant = uuid.uuid4()
        self.aggregate = uuid.uuid4()

    def event(self, kind='product', version=1, operation='created', amount='19.25',
              baseline=None, deleted=False, schema=2, aggregate=None):
        event_id = uuid.uuid4()
        fields = dict(event_id=event_id,event_hash=hashlib.sha256(event_id.bytes).hexdigest(),
            tenant_id=self.tenant,aggregate_type=kind,aggregate_id=aggregate or self.aggregate,
            aggregate_version=version,event_type=kind+'.'+operation,schema_version=schema,
            baseline_id=baseline,snapshot_available=schema==2,
            facts_hash=hashlib.sha256(str((kind,amount,deleted)).encode()).hexdigest() if schema==2 else None,
            deleted=deleted if schema==2 else None,currency='EUR' if kind!='customer' and schema==2 else None,
            amount=Decimal(amount) if kind!='customer' and schema==2 else None,
            stock=7 if kind=='product' and schema==2 else None,
            status='CONFIRMED' if kind=='order' and version>1 else 'CREATED' if kind=='order' else None,
            line_count=2 if kind=='order' else None,total_quantity=3 if kind=='order' else None)
        names=list(fields)
        self.owner.execute('INSERT INTO analytics.events('+','.join(names)+',occurred_at) VALUES('
            +','.join(['%s']*len(names))+',clock_timestamp())',list(fields.values()))
        return str(event_id)

    def db(self):
        connection,_=query.connection(self.identity)
        self.addCleanup(connection.close)
        return connection

    def batch(self):
        with publish.connect() as db:
            return db.execute('SELECT * FROM analytics.batches ORDER BY created_at DESC LIMIT 1').fetchone()

    def assert_single_publication(self,count=1):
        self.assertEqual('published',self.batch()['state'])
        self.assertEqual(count,self.db().execute('SELECT count(*) FROM events').fetchone()[0])
        self.assertEqual(1,len(lake.catalog().load_table(self.identity).metadata.snapshots))
        self.assertEqual('idle',publish.publish_once()['status'])

    def test_exact_amounts_baseline_and_late_deletion_replay(self):
        baseline=uuid.uuid4()
        self.event(amount='10.00')
        self.event(version=2,operation='deleted',amount='12.00',deleted=True)
        self.event(version=2,operation='snapshot',amount='12.00',deleted=True,baseline=baseline)
        self.event(amount='10.00')  # late old version must not resurrect deletion
        order=uuid.uuid4()
        self.event(kind='order',amount='38.50',aggregate=order)
        self.event(kind='order',version=2,operation='updated',amount='38.50',aggregate=order)
        self.event(kind='order',version=2,operation='snapshot',amount='38.50',aggregate=order,baseline=baseline)
        self.event(kind='customer',aggregate=uuid.uuid4(),schema=1)
        self.assertEqual(8,publish.publish_once()['rows'])
        db=self.db()
        self.assertEqual((2,Decimal('50.50')),db.execute('SELECT count(*),sum(amount) FROM current_state').fetchone())
        self.assertEqual(0,db.execute("SELECT count(*) FROM current_state WHERE aggregate_type='product' AND NOT deleted").fetchone()[0])
        self.assertEqual(1,db.execute('SELECT count(*) FROM events WHERE NOT snapshot_available AND amount IS NULL').fetchone()[0])
        groups=query.summary(db,str(baseline))
        self.assertEqual(2,len(groups)); self.assertEqual({'12.00','38.50'},{g['amount'] for g in groups})
        self.assert_single_publication(8)

    def test_batch_bound_and_maximum_decimal_are_exact(self):
        for _ in range(1001):
            self.event(aggregate=uuid.uuid4(),amount='0.01')
        self.assertEqual(1000,publish.publish_once()['rows'])
        self.assertEqual(1,publish.publish_once()['rows'])
        self.assertEqual('idle',publish.publish_once()['status'])
        db=self.db()
        self.assertEqual((1001,Decimal('10.01')),db.execute('SELECT count(*),sum(amount) FROM events').fetchone())
        self.assertEqual(2,len(lake.catalog().load_table(self.identity).metadata.snapshots))
        self.event(kind='order',aggregate=uuid.uuid4(),amount='99999999999999.99')
        self.assertEqual(1,publish.publish_once()['rows'])
        self.assertEqual(Decimal('100000000000010.00'),self.db().execute('SELECT sum(amount) FROM events').fetchone()[0])

    def test_newer_legacy_event_does_not_present_older_facts_as_current(self):
        self.event(amount='19.25')
        self.event(version=2,operation='updated',schema=1)
        publish.publish_once()
        db=self.db()
        self.assertEqual(0,db.execute('SELECT count(*) FROM current_state').fetchone()[0])
        self.assertEqual(1,db.execute('SELECT count(*) FROM latest_state WHERE NOT snapshot_available').fetchone()[0])
        self.event(version=2,operation='snapshot',amount='23.50',baseline=uuid.uuid4())
        publish.publish_once()
        self.assertEqual(Decimal('23.50'),self.db().execute('SELECT amount FROM current_state').fetchone()[0])

    def test_lost_commit_response_and_process_restart(self):
        self.event()
        original=requests.Session.post
        def lost_response(session,url,*args,**kwargs):
            response=original(session,url,*args,**kwargs)
            if '/tables/' in url:
                self.assertEqual(200,response.status_code)
                raise requests.ConnectionError('injected lost commit response')
            return response
        with patch.object(requests.Session,'post',lost_response),patch.object(publish.DurableCatalog,'resolved',side_effect=requests.ConnectionError('injected resolution outage')):
            with self.assertRaises(CommitStateUnknownException):publish.publish_once()
        saved=self.batch(); self.assertEqual('committing',saved['state'])
        request=json.dumps(saved['commit_request'],sort_keys=True)
        self.assertEqual('published',publish.publish_once()['status'])
        self.assertEqual(request,json.dumps(self.batch()['commit_request'],sort_keys=True))
        self.assertEqual(saved['snapshot_id'],self.batch()['snapshot_id'])
        self.assert_single_publication()

    def test_actual_process_exit_after_catalog_commit(self):
        self.event()
        process=multiprocessing.get_context('spawn').Process(target=crash_after_committed_http,args=(self.identity,))
        process.start();process.join(45)
        if process.is_alive():
            process.kill();process.join(5)
            self.fail('Crash fixture exceeded its process bound')
        self.assertEqual(73,process.exitcode)
        saved=self.batch();self.assertEqual('committing',saved['state'])
        self.assertEqual('published',publish.publish_once()['status'])
        self.assertEqual(saved['snapshot_id'],self.batch()['snapshot_id'])
        self.assert_single_publication()

    def test_unsent_commit_retries_exact_request(self):
        self.event()
        original=requests.Session.post
        def unavailable(session,url,*args,**kwargs):
            if '/tables/' in url:raise requests.Timeout('injected catalog unavailable before commit')
            return original(session,url,*args,**kwargs)
        with patch.object(requests.Session,'post',unavailable):
            with self.assertRaises(CommitStateUnknownException):publish.publish_once()
        saved=self.batch();self.assertEqual('committing',saved['state'])
        self.assertEqual(0,len(lake.catalog().load_table(self.identity).metadata.snapshots))
        self.assertEqual('published',publish.publish_once()['status'])
        self.assertEqual(saved['commit_request'],self.batch()['commit_request'])
        self.assert_single_publication()

    def test_conflicting_catalog_head_blocks_new_batches(self):
        self.event()
        original=requests.Session.post
        def unavailable(session,url,*args,**kwargs):
            if '/tables/' in url:raise requests.Timeout('injected transport failure')
            return original(session,url,*args,**kwargs)
        with patch.object(requests.Session,'post',unavailable):
            with self.assertRaises(CommitStateUnknownException):publish.publish_once()
        saved=self.batch()
        with publish.connect() as db:rows=publish.batch_rows(db,saved)
        # A separate writer advances main; recovery must not rebase the old batch.
        table=lake.catalog().load_table(self.identity)
        table.append(lake.arrow_table(rows),snapshot_properties={'test.external-writer':'true'})
        self.event(version=2,operation='updated')
        with self.assertRaises(CommitStateUnknownException):publish.publish_once()
        self.assertEqual('committing',self.batch()['state'])
        self.assertEqual(saved['commit_request'],self.batch()['commit_request'])
        self.assertEqual(1,self.owner.execute('SELECT count(*) FROM analytics.batches').fetchone()[0])
        self.assertEqual(1,self.owner.execute('SELECT count(*) FROM analytics.batch_items').fetchone()[0])

    def test_writer_gate_and_immutable_membership(self):
        self.event()
        with publish.writer():
            with self.assertRaises(RuntimeError):publish.publish_once()
        with publish.writer() as db:
            batch=publish.prepare(db);self.assertEqual(1,len(publish.batch_rows(db,batch)))
        with publish.connect() as db:
            with self.assertRaises(psycopg.errors.InsufficientPrivilege):
                db.execute("UPDATE analytics.batches SET checksum='modified'")
            with self.assertRaises(psycopg.errors.InsufficientPrivilege):
                db.execute('DELETE FROM analytics.batch_items')
        self.assertEqual('published',publish.publish_once()['status'])

    def test_reader_cannot_write_catalog_or_objects_or_reach_filer(self):
        self.event();publish.publish_once()
        reader=lake.credentials('reader')
        s3=boto3.client('s3',endpoint_url='http://s3:8333',aws_access_key_id=reader['s3_key'],
            aws_secret_access_key=reader['s3_secret'],region_name='us-east-1',
            config=Config(connect_timeout=3,read_timeout=10,retries={'max_attempts':0}))
        with self.assertRaises(ClientError) as error:
            s3.put_object(Bucket='warehouse',Key='legacy/forbidden.txt',Body=b'forbidden')
        self.assertIn(error.exception.response['ResponseMetadata']['HTTPStatusCode'],(401,403))
        token=lake.access_token(reader)
        response=requests.post('http://polaris:8181/api/catalog/v1/legacy/namespaces/tests/tables',
            headers={'Authorization':'Bearer '+token},json={'name':'forbidden','schema':lake.SCHEMA.model_dump(by_alias=True)},timeout=10)
        self.assertEqual(403,response.status_code)
        with self.assertRaises(socket.gaierror):socket.getaddrinfo('seaweed-core',8888)
        self.assertEqual(1,self.db().execute('SELECT count(*) FROM events').fetchone()[0])


if __name__=='__main__':unittest.main()

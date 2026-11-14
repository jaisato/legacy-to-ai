"""One durable batch at a time; replay the original catalog CAS after uncertainty."""
import hashlib
import json
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from decimal import Decimal

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from pyiceberg.catalog.rest import CommitTableRequest, CommitTableResponse
from pyiceberg.exceptions import CommitStateUnknownException
from pyiceberg.table import TableIdentifier

from lake import BoundedCatalog, FIELDS, IDENTIFIER, arrow_table, catalog

COLUMNS = ','.join('e.' + field[0] for field in FIELDS)
LOCK = 7410295


def connect():
    return psycopg.connect('', autocommit=True, row_factory=dict_row, connect_timeout=3,
        options='-c statement_timeout=10000 -c lock_timeout=3000 -c idle_in_transaction_session_timeout=15000')


def canonical(value):
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, Decimal):
        return format(value, '.2f')
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).isoformat(timespec='microseconds')
    raise TypeError('Unsupported analytical value')


def checksum(rows):
    body = json.dumps(rows, default=canonical, sort_keys=True, separators=(',', ':'))
    return hashlib.sha256(body.encode()).hexdigest()


@contextmanager
def writer():
    with connect() as db:
        if not db.execute('SELECT pg_try_advisory_lock(%s) AS locked', (LOCK,)).fetchone()['locked']:
            raise RuntimeError('Another analytical publisher is active')
        try:
            yield db
        finally:
            db.execute('SELECT pg_advisory_unlock(%s)', (LOCK,))


def prepare(db):
    with db.transaction():
        existing = db.execute("SELECT * FROM analytics.batches WHERE state<>'published'").fetchone()
        if existing:
            return existing
        rows = db.execute(f'''SELECT {COLUMNS} FROM analytics.events e
            WHERE NOT EXISTS(SELECT FROM analytics.batch_items i WHERE i.event_id=e.event_id)
            ORDER BY e.event_id LIMIT 1000''').fetchall()
        if not rows:
            return None
        batch_id = uuid.uuid4()
        db.execute("INSERT INTO analytics.batches(id,state,checksum,item_count) VALUES(%s,'prepared',%s,%s)",
                   (batch_id, checksum(rows), len(rows)))
        with db.cursor() as cursor:
            cursor.executemany('INSERT INTO analytics.batch_items(event_id,batch_id) VALUES(%s,%s)',
                               [(row['event_id'], batch_id) for row in rows])
        return db.execute('SELECT * FROM analytics.batches WHERE id=%s', (batch_id,)).fetchone()


def batch_rows(db, batch):
    rows = db.execute(f'''SELECT {COLUMNS} FROM analytics.events e
        JOIN analytics.batch_items i ON i.event_id=e.event_id WHERE i.batch_id=%s ORDER BY e.event_id''',
        (batch['id'],)).fetchall()
    if len(rows) != batch['item_count'] or checksum(rows) != batch['checksum']:
        raise RuntimeError('Immutable batch membership/checksum mismatch')
    return rows


def validate_request(request, batch):
    value = request.model_dump(mode='json', by_alias=True)
    if value['identifier'] != {'namespace': list(IDENTIFIER[:-1]), 'name': IDENTIFIER[-1]}:
        raise RuntimeError('Unexpected commit identifier')
    requirements = value['requirements']
    uuids = [r['uuid'] for r in requirements if r['type'] == 'assert-table-uuid']
    refs = [r for r in requirements if r['type'] == 'assert-ref-snapshot-id' and r['ref'] == 'main']
    updates = value['updates']
    snapshots = [u['snapshot'] for u in updates if u['action'] == 'add-snapshot']
    references = [u for u in updates if u['action'] == 'set-snapshot-ref' and u['ref-name'] == 'main']
    if len(uuids) != 1 or len(refs) != 1 or len(snapshots) != 1 or len(references) != 1 or len(updates) != 2:
        raise RuntimeError('Commit must contain exactly one snapshot and the original main CAS')
    snapshot = snapshots[0]
    props = snapshot['summary']
    if (props.get('legacy.batch-id') != str(batch['id']) or props.get('legacy.checksum') != batch['checksum']
            or props.get('added-records') != str(batch['item_count'])
            or references[0]['snapshot-id'] != snapshot['snapshot-id']):
        raise RuntimeError('Commit snapshot differs from durable batch')
    return str(uuids[0]), snapshot['snapshot-id']


class DurableCatalog(BoundedCatalog):
    def __init__(self, name, *, ledger, batch, **properties):
        self.ledger, self.batch = ledger, batch
        super().__init__(name, **properties)

    def resolved(self):
        table = self.load_table(IDENTIFIER)
        if str(table.metadata.table_uuid) != str(self.batch['table_uuid']):
            raise CommitStateUnknownException('Analytical table identity changed; publication blocked')
        snapshot = table.snapshot_by_id(self.batch['snapshot_id'])
        if snapshot is None:
            return None
        props = snapshot.summary.model_dump(by_alias=True)
        if (props.get('legacy.batch-id') != str(self.batch['id']) or props.get('legacy.checksum') != self.batch['checksum']
                or props.get('added-records') != str(self.batch['item_count'])):
            raise CommitStateUnknownException('Snapshot identity/checksum mismatch; publication blocked')
        return CommitTableResponse(metadata=table.metadata, metadata_location=table.metadata_location)

    def commit_table(self, table, requirements, updates):
        request = CommitTableRequest(identifier=TableIdentifier(namespace=IDENTIFIER[:-1], name=IDENTIFIER[-1]),
                                     requirements=requirements, updates=updates)
        table_uuid, snapshot_id = validate_request(request, self.batch)
        # This transaction completes BEFORE any catalog POST. It contains no credentials.
        with self.ledger.transaction():
            changed = self.ledger.execute('''UPDATE analytics.batches SET state='committing',table_uuid=%s,
                snapshot_id=%s,commit_request=%s WHERE id=%s AND state='prepared' RETURNING *''',
                (table_uuid, snapshot_id, Jsonb(request.model_dump(mode='json', by_alias=True)), self.batch['id'])).fetchone()
            if changed is None:
                raise CommitStateUnknownException('Batch already has a durable request; use recovery')
            self.batch = changed
        return self.send_original(table, request)

    def send_original(self, table, request):
        # Crucially, all failures escape PyIceberg as UNKNOWN, not CommitFailed or
        # ValidationException: those exception classes trigger deletion of staged files.
        try:
            return super().commit_table(table, tuple(request.requirements), tuple(request.updates))
        except Exception:
            try:
                answer = self.resolved()
                if answer:
                    return answer
            except Exception:
                pass
            raise CommitStateUnknownException('Catalog outcome unresolved; original request and files retained') from None


def publish_once():
    with writer() as db:
        batch = prepare(db)
        if batch is None:
            return {'status': 'idle'}
        rows = batch_rows(db, batch)
        client = catalog(DurableCatalog, ledger=db, batch=batch)
        table = client.load_table(IDENTIFIER)
        if table.properties.get('commit.retry.num-retries') != '0':
            raise RuntimeError('Automatic commit retry/rebase must remain disabled')
        if batch['state'] == 'prepared':
            table.append(arrow_table(rows), snapshot_properties={
                'legacy.batch-id': str(batch['id']), 'legacy.checksum': batch['checksum']})
        else:
            request = CommitTableRequest.model_validate(batch['commit_request'])
            identity, snapshot = validate_request(request, batch)
            if identity != str(batch['table_uuid']) or snapshot != batch['snapshot_id']:
                raise CommitStateUnknownException('Durable request identity mismatch')
            if client.resolved() is None:
                client.send_original(table, request)
        if client.resolved() is None:
            raise CommitStateUnknownException('Catalog has not confirmed the persisted snapshot')
        db.execute("UPDATE analytics.batches SET state='published',published_at=clock_timestamp() WHERE id=%s AND state='committing'", (batch['id'],))
        return {'status': 'published', 'batch_id': str(batch['id']), 'rows': batch['item_count']}


if __name__ == '__main__':
    try:
        print(json.dumps(publish_once()), flush=True)
    except Exception:
        raise SystemExit('Publication failed or unresolved; inspect the durable batch ledger before retrying') from None

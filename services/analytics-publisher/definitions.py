"""Dagster schedules work; the PostgreSQL ledger decides what can be published."""
from dagster import DefaultSensorStatus, Definitions, RunRequest, RunsFilter, DagsterRunStatus, SkipReason, job, op, sensor
from publish import publish_once, connect


@op
def publish_batch(context):
    try:
        outcome = publish_once()
    except Exception:
        raise RuntimeError('Publication blocked or unavailable; inspect the durable batch ledger') from None
    context.log.info('Analytical publication: %s', outcome)


@job(tags={'dagster/max_runtime': 180})
def analytical_publication():
    publish_batch()


@sensor(job=analytical_publication, minimum_interval_seconds=10,
        default_status=DefaultSensorStatus.RUNNING)
def pending_analytics(context):
    # The writer lock, immutable membership and unresolved-request guard are the
    # authority even if sensor evaluations/runs repeat or overlap after a restart.
    active = context.instance.get_runs(filters=RunsFilter(job_name='analytical_publication', statuses=[
        DagsterRunStatus.QUEUED, DagsterRunStatus.NOT_STARTED, DagsterRunStatus.STARTING,
        DagsterRunStatus.STARTED, DagsterRunStatus.CANCELING]), limit=1)
    if active:
        yield SkipReason('A publication run is already pending')
        return
    with connect() as db:
        pending = db.execute("""SELECT EXISTS(SELECT FROM analytics.batches WHERE state<>'published')
            OR EXISTS(SELECT FROM analytics.events e WHERE NOT EXISTS(
                SELECT FROM analytics.batch_items i WHERE i.event_id=e.event_id)) AS pending""").fetchone()['pending']
    if pending:
        yield RunRequest(run_key=None)
    else:
        yield SkipReason('All staged events are published')


definitions = Definitions(jobs=[analytical_publication], sensors=[pending_analytics])

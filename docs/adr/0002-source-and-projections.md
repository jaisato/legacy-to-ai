# Source authority and replayable projections

Use PostgreSQL as the commerce authority. Commit every business update and
its outbox event in one transaction. Debezium publishes versioned notifications
to Kafka. The indexer persists receipts before acknowledging offsets, fetches
the source projection and applies the newest authorized version. Idempotent
writes, versioned point IDs and tombstones make duplicates and late arrivals
safe. Search resolves Qdrant candidates against the source at request time.

The analytics consumer has its own ledger keyed by event ID. Iceberg
publication persists a batch identity and resolves uncertain commits before
retrying. The read path can reconcile source facts independently through
DuckDB. These mechanisms provide retry-safe effects within their documented
boundaries. Delivery remains at least once.

The project retains one index generation for rollbacks, with continuing
updates while retained. Maintenance and recovery cost, including work on
retained generations, is part of the workload to measure.

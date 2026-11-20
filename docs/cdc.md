# Change data capture

The source writes notifications to `commerce.outbox` in the business transaction.
Debezium 3.3.1.Final reads PostgreSQL 17 WAL using `pgoutput` and the pre-created
`legacy_outbox_publication`; Kafka 4.1.1 persists the stream. Image digests are
pinned in Compose. Kafka and Connect have no published host ports.

## Contracts

`docker/cdc/connector.json` is the same configuration exercised by the real
Testcontainers integration. It uses the documented [Outbox Event Router](https://debezium.io/documentation/reference/3.3/transformations/outbox-event-router.html).

- Topics: `legacy.events.customer`, `legacy.events.product`, `legacy.events.order`,
  `legacy.events.support_ticket`. Search and analytics do not subscribe to the
  support ticket topic. Automatic topic creation is disabled, so `kafka-init` must
  create it before the source opens a ticket; otherwise the connector task fails.
- Each topic has three partitions. The key is `tenant UUID:type:aggregate UUID`.
- Values are JSON matching `contracts/event-v1.schema.json`; `id` and `event_type`
  headers carry the event UUID and operation. No customer name/email is published.
- Initial snapshots explicitly sort by aggregate key and numerical version using
  [snapshot query overrides](https://debezium.io/documentation/reference/3.3/connectors/postgresql.html#postgresql-property-snapshot-select-statement-overrides).
  Live WAL delivery retains source transaction order within each aggregate key.
- Delivery is at least once. Restarts can replay already delivered event IDs;
  every downstream projection must deduplicate and reject obsolete versions.
- `occurred_at` in the JSON payload is the business clock. Kafka record timestamps
  use Debezium's default. The PostgreSQL `timestamptz` column must not be assigned
  directly to the SMT's INT64 timestamp setting.

## Startup and diagnosis

`make local-up` provisions the dedicated replication account after migrations,
creates/verifies Kafka topic contracts, starts Connect and explicitly runs the
bootstrap-profile connector registration. The monolith has no Kafka/Connect
startup dependency: it can start or restart while CDC is unavailable. The full
`make local-up` command still fails if its separate CDC registration step fails.
Registration contains `${env:CDC_PASSWORD}`, not a stored password literal. The
secret is generated in ignored mode-0600 `.env.local` and resolved inside Connect.

`make cdc-check` checks connector/task status without updating configuration.
`make local-check` runs the commerce HTTP smoke and checks CDC status afterwards.
`make test-cdc` runs the full suite including real PostgreSQL/Kafka/Connect and
HTTP mutations. Routine `make test` checks schema compatibility but skips the
explicit CDC integration scenario. CI runs both profiles.

The application readiness endpoint proves its source database, not downstream
freshness. A healthy Connect HTTP process alone does not prove a healthy task;
use `cdc-check`. Errors are fatal rather than silently skipped. Inspect Connect
logs privately for diagnostics; do not publish configuration/secret files.

## Privileges and storage

`legacy_cdc` has no superuser, database creation or role creation privileges; SQL
SELECT is granted only on outbox. Provisioning owns publication creation. The
PostgreSQL REPLICATION privilege is nevertheless powerful: publication/table
filters are connector configuration, not a general security boundary against a
malicious replication client. Keep this account and the network private.

Kafka's non-root process uses a persistent named volume. A networkless one-shot
container with only CHOWN capability initializes that volume's root ownership.
Connect configs, offsets and status use compacted internal topics with one
partition and replication factor one. Topic provisioning verifies effective
settings and refuses drift instead of silently changing partition counts.

Domain events target seven-day **or** 1 GiB-per-partition retention, whichever
is reached first. Kafka deletes eligible closed segments periodically; this is
not an instantaneous disk-usage ceiling. The single broker is not high availability. PostgreSQL caps
retained slot WAL at 2 GiB; an extended outage can invalidate the slot. Monitor
slot lag/disk before this limit. This limit protects disk, not event durability
for arbitrarily long outages.

No automatic outbox cleanup is enabled. A future cleanup must consider downstream
checkpoints, Kafka retention, tombstone lifetime and backup/recovery guarantees.
Do not delete slots or reset offsets as a routine restart procedure. If the WAL
position is unavailable, stop ingestion and explicitly recover/re-snapshot the
retained source outbox with version-aware consumers. If retained source history
is insufficient, rebuild current projections from the source inventory; complete
historical recovery then requires a suitable backup. Never claim an offset reset
proves zero data loss.

Production TLS/authentication, alerting, automated restoration and downstream
reconciliation remain later phases; a local successful CDC test is not a remote
production deployment.

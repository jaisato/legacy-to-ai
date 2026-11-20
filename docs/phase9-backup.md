# Backup and restore drill

A cold backup captures PostgreSQL (commerce, index ledger, analytical staging,
Polaris and Dagster metadata), Kafka (including Connect's configuration
and offsets), Qdrant, SeaweedFS (Iceberg data and metadata files) and Dagster
compute storage. Plan a maintenance window and stop the Compose stack
gracefully. This lets the database and broker finish their shutdowns and
preserves a consistent cut across the services. Keep the deployment lock
held by the operator for the maintenance window. Qdrant can also be rebuilt
from source with the generation and backfill runbooks.

Generate and store the backup passphrase in an owner-only file held apart
from the archive. The backup streams compressed data into GPG with AES256.
The archive has owner-only permissions and is published atomically when the
copy and encryption succeed. Keep an encrypted copy outside the VPS.
The application environment, tunnel and model credentials live in separate
secret storage. The restoration operator needs the matching database/S3/catalog
credentials, exact compatible images and model manifest. Model blobs can be
downloaded again by the pinned initializers.

With all services stopped, set the source project and call the backup utility.

```sh
make backup BACKUP_ARGS='--project legacy-to-ai-prod --archive /secure/backup.tar.gz.gpg --key-file /separate/passphrase'
make restore-check BACKUP_ARGS='--project legacy-to-ai-drill-example --archive /secure/backup.tar.gz.gpg --key-file /separate/passphrase'
```

The restore utility requires fresh, project-labeled volumes. Use a new drill
project name if decryption or extraction fails. It will not overwrite an
existing volume. Do not share the passphrase with the archive. For a local
test, the same command accepts the local `legacy-to-ai` project as source.

After extraction, start the matching Compose stack with the **drill project
name** and separate port bindings if browser access is needed. Keep ingress
disabled. Confirm PostgreSQL readiness, source counts and outbox identities.
Check Kafka topics and Connect's saved state, then bring up search with the
pinned embedding model, inspect the active generation and verify a known source
entity. Start SeaweedFS and Polaris and verify a DuckDB Iceberg read against
the backup-time counts. Retain timings and differences. Only then use the
recovered state for any subsequent promotion.

A local encrypted fixture round trip checked all five volumes and recovered
files with their original owner. The real local archive drill is recorded
with the execution evidence.

On 2026-11-20 the native stack was stopped, copied to a 49.4 MiB encrypted
archive and restarted with its original volumes. Restore to
`legacy-to-ai-drill-native` booted PostgreSQL, Kafka, Qdrant, SeaweedFS and
Polaris from the restored volumes. Source outbox, completed index receipts,
analytics staging and published acknowledgement counts each matched at 804.
An independent DuckDB Iceberg read matched 804 rows and 804 distinct event
IDs. All three application event topics were present in the restored broker.
The drill services were stopped after verification and retained for inspection.
Local reports are in `.local/phase9-evidence`. Remote recovery and a live
traffic rollback require the destination host and release credentials.

New archives record the backup tools' commit and the Compose services' image
IDs separately. The tools checkout is not evidence of the built versions that
were deployed in the originating stack.

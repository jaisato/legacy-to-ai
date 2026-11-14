# Phase 5 — transactional analytical history

Phase 5 is implemented and validated in native Docker. This record distinguishes the compatible event contract, transactional source, durable ingestion and persistent analytical publication; final publication is gated by pull-request CI.

## Feature sequence and rollout

1. Publish the immutable v2 schema and upgrade the search/replay reader to accept v1 and v2. Keep the producer on v1 until the reader is deployed. The shared corpus is checked by the JSON Schema validator and the actual search parser.
2. Emit v2 snapshots from the existing source transaction. Preserve v1 in retained Kafka/outbox history. Customers carry only business deletion state; their search no-index marker is not a business deletion. Products carry deletion, exact price/currency and stock. Orders carry exact total/currency, status, line count and total quantity. No names, emails, descriptions or customer ownership links enter analytical facts.
3. Add a Go Kafka consumer with a separate PostgreSQL staging database, least-privilege roles, receipt-before-offset ordering, collision detection, quarantine without storing invalid payloads, and restart/rebalance tests.
4. Add persistent REST catalog/S3 storage and Dagster/PyIceberg publication with a durable batch ledger. Resolve uncertain catalog commits before preparing another batch. Query independently with DuckDB and reconcile current-state counts/amounts, including deletion, duplicate delivery, replay, outages and a lost commit response.

Each feature is reviewed and tested before merge. Deployment order is consumer compatibility before producer activation. Older search binaries reject v2; rolling them back after producer activation requires restoring a v2-capable reader, not assuming v1 compatibility in the reverse direction.

## Contract and history

`contracts/event-v1.schema.json` remains unchanged. `event-v2.schema.json` requires a small, closed `analytics` object selected by aggregate type. Monetary values are canonical nonnegative decimal strings with exactly two fractional digits, avoiding float conversion and preserving maximum legal totals. `*.snapshot` requires a canonical `baseline_id` identifying an explicit consistent current-state bootstrap; it is not a historical create or sale. Mutation events must omit that field. Source outbox uniqueness remains enforced for ordinary mutations; baseline snapshots use their own execution/aggregate identity and do not increment business versions.

V1 rows have `snapshot_available=false`. Fetching today's source state for an old event would invent history and is prohibited. Current-state queries choose the highest aggregate version and apply tombstones; an older snapshot must never resurrect a newer deletion. Repeated order snapshots/status changes must not be summed as separate sales. Analytical history can retain deleted-state facts; immediate physical erasure across old Iceberg snapshots is not claimed.

The search service validates the complete v2 shape but continues to fetch authorized current projections from the source. Kafka facts never replace its source authorization/hydration or embedding document contract.

## Publication invariants

The staging database is the work ledger; Dagster sensor cursors and run keys are not deduplication guarantees. Every batch has stable membership and a checksum. Before sending a catalog commit, persist its exact requirements, updates, table UUID and generated snapshot ID, excluding credentials. Retry that exact request against its original main-snapshot condition; do not append again after a timeout or silently rebase. Verify the snapshot and batch checksum when resolving a lost response. Block new writes/maintenance while the outcome is unresolved, and preserve referenced files.

PyIceberg 0.12 introduces internal conflict retry/cleanup behavior. The publisher must pin and inspect its implementation, disable automatic rebase for the durable request path, and preserve files using the supported unknown-commit outcome when resolution is unavailable. See [PyIceberg configuration](https://py.iceberg.apache.org/configuration/) and the [Iceberg REST specification](https://github.com/apache/iceberg/blob/main/open-api/rest-catalog-open-api.yaml). Runtime fault tests, rather than snapshot properties alone, must establish the result.

For bounded Kafka batches, use `BlockRebalanceOnPoll`, `PollRecords` and `AllowRebalance`; commit offsets only for records durably handled in partition order. See the [franz-go consumer example](https://github.com/twmb/franz-go/tree/master/examples/goroutine_per_partition_consuming).

## Functional acceptance

Persistent native Docker startup/restart, v1/v2 staging, duplicates/collisions, invalid-record quarantine, source rollback atomicity, consumer restart/rebalance, lost catalog response, process termination after catalog commit, exact replay, independent Iceberg reads and source reconciliation have passed. The phase 8 freshness/load targets remain separate acceptance work.

## Contract feature verification

The producer is unchanged in this feature. The v1 schema remains byte-for-byte unchanged. The v2 corpus contains 17 accepted and 160 rejected records, shared between the schema validator and actual consumer parser. It covers exact money, deletion, baseline correlation, unknown/PII fields, numeric overflow, wrong types, routing and malformed identifiers.

Local evidence is retained in `.local/phase5-evidence/contract/`. The first full search run failed because an unchanged valid deleted-customer fixture had been included among invalid examples; the corpus was corrected and the failure report retained. The corrected pre-baseline full suite passed 84 tests and coverage checks. After adding the baseline correlation requirement, four focused search/legacy-contract tests and four JSON-schema/v1-compatibility tests passed. Final full CI remains the publication gate. No source producer or live data changes are included in this feature.

## Transactional producer and explicit baseline

Source mutations now emit v2 facts inside the business transaction. The writer requires an active transaction and checks the exact aggregate version. `make analytics-baseline` creates a baseline UUID before calling the internal API; preserve this UUID and use `BASELINE_ID=<uuid> make analytics-baseline-status` or repeat creation with the same UUID after an uncertain response. A dedicated analytics credential is required. Deploy the compatible search reader before activating this producer.

The baseline uses one MVCC statement for outbox insertion and its immutable grouped reconciliation summary. It includes tombstones, does not increment business versions, and is idempotent even after subsequent mutations. Concurrent baseline attempts fail with a retryable response; 100,000 aggregates, 10,000 audit runs and database statement/lock timeouts bound the operation. Ordinary mutation version uniqueness and append-only audit grants remain enforced after provisioning. This is a bounded bootstrap, not an unlimited export or historical reconstruction.

Local full `clean verify -Dcdc.tests=true` passed, including CDC and coverage checks. Six added tests cover exact historical amounts, deletion, authorization, idempotency, rollback, bounds, privileges and transaction/version enforcement. The first attempt was stopped while a large disposable fixture's FK teardown was still running; logs and thread dump are retained. Teardown now verifies absence of dependent orders and uses a dedicated test-only superuser connection to disable triggers during that fixture deletion. The focused suite then passed in 18 seconds and the full suite in 126 seconds. Production constraint handling is unchanged. Evidence: `.local/phase5-evidence/producer/`.

## Durable Go ingestion

`make analytics-up` starts a separately authenticated `legacy_analytics` database, immutable receipt/event/version tables and the Go consumer. The scratch runtime image runs as UID 10001 without a shell, writable filesystem, host ports or source database credentials. Migrations use a separate owner role and checksum ledger. Publisher and reader roles can only read staged facts; invalid raw payloads and arbitrary v1 trace/event-type text are never retained. Exact decimal amounts remain PostgreSQL numeric values, not floats.

A maximum of 100 returned records is sorted by topic/partition/offset and committed in one database transaction before Kafka offsets. A database or offset-commit error ends the session so the next process replays its uncommitted batch. Receipts deduplicate delivery, immutable event IDs detect collisions, and aggregate-version fact hashes prevent contradictory snapshots. Repeated identical facts from an explicit baseline are valid. Invalid input is quarantined by hash and reason; a reused Kafka offset with different bytes stops ingestion. Two million staged events and five million receipts bound growth; capacity exhaustion rolls back the whole batch and stops progress instead of dropping data. No automatic retention/purge is implemented.

The exact franz-go 1.22.3 source distinguishes initial positioning from reset behavior: initial consumption begins at the earliest retained offset, while `NoResetOffset` makes out-of-range recovery fail closed. An assignment hook checks retained offsets against durable receipts when Kafka group offsets have expired. A fresh installation cannot prove history preceding retained Kafka data; use an explicit source baseline for current-state reconciliation. The baseline does not recreate missing history. Cluster identity is pinned in the ledger; restore broker data and analytics state coherently. Do not reuse a Kafka cluster identity to silently replace its data.

Verification: the isolated native Docker harness uses real PostgreSQL and Kafka, race detection and a minimum 85% Go **statement** coverage gate (distinct from the Java branch coverage gate). The final local run passed 15 tests with 86.3% statement coverage, including the 177-record shared contract corpus, concurrent duplicates, event/version collisions, invalid-record quarantine, capacity rollback/recovery, receipt-insert failure, a lost offset commit followed by restart, two-consumer rebalance/departure, expired-offset retention loss, runtime health/database outage, migration drift and graceful shutdown. The shutdown test initially exposed normal cancellation being reported as a failed batch; that behavior was corrected and the full suite rerun. Earlier compile/harness setup failures and all reports remain under `.local/phase5-evidence/ingest/` and `.local/ingest-*.log`. Iceberg publication, independent reads and final end-to-end reconciliation remain required.

## Persistent publication and independent reads

The native analytical stack pins Polaris 1.8.0 (PostgreSQL REST catalog), SeaweedFS
4.53 (persistent S3), Dagster 1.13.30, PyIceberg 0.12.0, PyArrow 26.0.1 and DuckDB
2.0.0. Python dependencies are locked by wheel hash for CPython 3.12 Linux x86_64.
The official DuckDB `httpfs`, `avro` and `iceberg` binaries are installed and hash
verified while building the image; runtime auto-install is disabled. No host cloud
credential discovery/mount is required. Polaris and PyArrow receive explicit
scoped S3 credentials, STS is disabled for this backend, and credentials are not
vended to clients. The S3 frontend alone joins the private backend network, so
query clients cannot address the unauthenticated filer by service name.

A separate PostgreSQL ledger stores stable batches (at most 1,000 events), immutable
membership/checksum, the table UUID, snapshot ID and exact Iceberg commit request.
A session advisory lock and unique unresolved-batch constraint serialize publishers.
Only `prepared → committing → published` proceeds; a request is durable before
sending HTTP. On an uncertain result, a fresh process verifies the original snapshot
and checksum or retries the exact original request with its original main-snapshot
condition. It never silently rebases. Conflicts remain unresolved and block later
batches. The wrapper converts uncertain catalog errors to PyIceberg's unknown
commit outcome so its conflict cleanup cannot delete potentially committed files.

Dagster runs a daemon, gRPC code service and internal web service with PostgreSQL
run storage and persistent logs. The sensor skips when work is absent or a run is
already pending, and the run coordinator allows one run at a time. These are
scheduling conveniences: duplicate runs still go through the durable writer gate.
The query service has separate catalog and S3 read credentials. REST discovers the
current metadata location; DuckDB reads Iceberg files independently. Current state
selects the highest business version and applies deletion; a newer v1 event with
unavailable facts suppresses older facts, and the CLI reports the number of
aggregates whose latest state is unavailable. At equal version, a typed snapshot
can supply the missing facts; baseline reconciliation
selects the exact immutable baseline UUID. Repeated order updates are not repeated
sales.

### Recovery and limits

- Database/Kafka failures restart ingestion and replay uncommitted offsets. Inspect
  `analytics.receipts` reasons and `analytics.capacity`; do not delete receipts to
  hide collisions or force progress past capacity/retention loss.
- For a `committing` batch, restore catalog/S3 connectivity and let the publisher
  resolve/retry its saved request. Never clear the row, append a replacement batch,
  expire snapshots or remove orphan files while its outcome is unresolved.
- A changed table identity, missing/colliding snapshot or external main-head conflict
  requires investigation against the preserved request and catalog history. The
  implementation fails closed; it does not automatically discard history. No
  snapshot expiration, compaction or orphan-file removal job is enabled.
- The bootstrap bounds remain 100,000 source aggregates and 10,000 audit runs;
  staging bounds are two million events/five million receipts. S3 uses four 1 GiB
  volume slots in this native reference deployment. Provision capacity and a
  coordinated retention policy before larger workloads. No HA or production
  backup guarantee is implied.

The isolated suite exercises exact amounts, historical v1 absence, explicit baseline
selection, stale deletion replay, lost/unsent commit recovery, external-head conflict,
immutable membership, concurrent writer exclusion and reader permissions. The first
query attempt identified the Iceberg extension's additional `avro` dependency; it
is now explicitly pinned and loaded. Initial infrastructure failures (image-owned
volume permissions, a wrongly scoped telemetry flag, and missing explicit AWS
catalog credentials) are retained with their corrections in local evidence.
Native source reconciliation is recorded below. Full pull-request CI remains the
publication gate; passing these functional checks does not establish phase 8 load
or remote-production acceptance.

### Final local evidence (2026-11-14)

- PR #13 introduced the compatible reader/immutable contract, PR #14 transactional
  v2 snapshots/baselines, and PR #15 Go ingestion. All were reviewed and merged
  after successful complete CI.
- Source verification passed 55 tests with CDC enabled and its coverage gate.
  The final Go suite with the publication migration passed 15 tests under race
  detection at 86.8% statement coverage.
- The final isolated lake suite passed nine integration tests, including 1,001
  events across bounded batches, maximum exact monetary totals, unavailable newer
  legacy facts, a lost HTTP response, an unsent request and actual process exit
  immediately after a successful catalog commit. Each recovery preserves the
  persisted snapshot/request and avoids duplicate rows. A complete subsequent
  PostgreSQL/S3/catalog/Dagster restart preserved the same table UUID, snapshot ID
  and independently queried event.
- Native candidate `df28e44` started all analytical services healthy alongside the
  existing source/search stack. The source outbox, Go ledger and DuckDB/Iceberg
  initially contained **320 events** (176 v1 and 144 v2), with **320 distinct event IDs**,
  zero quarantines and two published batches. All 72 initial current aggregates had
  typed facts; no current aggregate relies on an unavailable older version.
- Baseline `513c2413-9fe3-4bb3-8a85-49707ee1d4ad` reconciled **72 entities** and every
  grouped count, exact amount, stock, status and quantity against its immutable
  source cut and remained identical when repeated after subsequent mutations.
  The native application check passed real catalog, order, cancellation, stock,
  authorization and CDC checks, producing eight additional source events and
  bringing the source to 75 entities. A subsequent baseline
  `51c3796a-ac19-43cd-886f-93db865e0fd7` reconciled all **75 entities** exactly.
  Final ledger/Iceberg state is **403 events / 403 distinct IDs**, 176 v1 and 227 v2,
  four published batches, zero quarantines and no unavailable current aggregates.
  Evidence is in
  `.local/phase5-evidence/lake-native/` and `.local/phase5-evidence/reconciliation/`.
  Isolated logs, including failed attempts and cleanup, are retained under
  `.local/phase5-evidence/lake/`; final isolated run:
  `20261114t184617-6749ad30`.

Phases 6–10 remain pending: authorized assistant/MCP/UI, observability, measured
quality/load/chaos acceptance, Hetzner/Cloudflare production with backup/restore,
and portfolio/release deliverables. No remote deployment or sustained freshness
SLA is claimed by this phase.

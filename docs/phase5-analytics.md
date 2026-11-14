# Phase 5 — transactional analytical history

Phase 5 is in progress. A compatible event reader is the first feature; an event schema alone is not a working analytics pipeline.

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

## Acceptance still required

Persistent native Docker startup/restart, v1/v2 staging, duplicates/collisions, invalid-record quarantine, source rollback atomicity, consumer restart/rebalance, lost catalog response, exact replay, independent Iceberg reads and source reconciliation must pass before this phase is complete. The phase 8 freshness/load targets remain separate acceptance work.

## Contract feature verification

The producer is unchanged in this feature. The v1 schema remains byte-for-byte unchanged. The v2 corpus contains 17 accepted and 160 rejected records, shared between the schema validator and actual consumer parser. It covers exact money, deletion, baseline correlation, unknown/PII fields, numeric overflow, wrong types, routing and malformed identifiers.

Local evidence is retained in `.local/phase5-evidence/contract/`. The first full search run failed because an unchanged valid deleted-customer fixture had been included among invalid examples; the corpus was corrected and the failure report retained. The corrected pre-baseline full suite passed 84 tests and coverage checks. After adding the baseline correlation requirement, four focused search/legacy-contract tests and four JSON-schema/v1-compatibility tests passed. Final full CI remains the publication gate. No source producer or live data changes are included in this feature.

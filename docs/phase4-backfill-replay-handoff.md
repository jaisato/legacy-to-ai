# Phase 4 feature 2 — force backfill and controlled quarantine recovery

Base: main `28eead4f497b48707e2f876a89e3bf69a33b598c`, inventory/repair PR #9 merged. Branch `feat/backfill-replay`. Independent review and verification passed; publication follows the frozen candidate checks. This checkpoint contains backfill/replay only: versioned generations, alias switching and model migration remain pending.

## Reviewable scope

- Index V4 migration: durable recovery jobs, immutable canonical event-ID/hash admission registry seeded from valid existing receipts, force-embedding flags on runs/repairs. `docker/index/provision.sh` grants recovery access explicitly and denies registry UPDATE/DELETE and Flyway access.
- `EventAdmission`, `Inbox`: shared transactional event identity arbitration and monotonic desired-state updates. Normal duplicate receipt behavior remains idempotent; event-ID collisions cannot race normal admission versus replay.
- `RecoveryJobs`, `RecoveryController`, `RetainedNotification`: dedicated admin authorization, durable request identity/progress, projection retry, exact retained-offset replay and bounded broker calls.
- `Reconciliation`: typed backfill startup outcomes and a durable `force_embeddings` path; existing reconciliation retains inspect/reuse behavior.
- `scripts/recover.py`, `scripts/test-real-backfill.py`, maintenance mount/Makefile, README and plan status. `IndexIntegrationTest`, `RecoveryKafkaTest`, `RecoveryContractTest` add focused coverage; no test exclusions or threshold changes.

## Behavior and safety boundaries

Backfill captures an immutable source inventory and copies `force_embeddings=true` into every admitted source repair job. It refetches current projections under the existing shared fence/aggregate lock and embeds all live projections even if vector metadata matches. This corrects finite wrong vectors whose metadata is intact, as well as empty/missing Qdrant storage. It does not clear inbox/state/history or reset Kafka offsets. Customer/deleted projections never embed; current source versions/tombstones win over stale snapshots and future physical point versions remain preserved. The model/template/physical collection are the current pinned BGE ones; no arbitrary model selection or generation rebuild is implied.

Recovery `PUT /internal/v1/admin/recovery/{request UUID}` accepts only a typed backfill/projection/notification request. Same ID and same target is idempotent; differing targets conflict. There are at most 10,000 recovery audit rows; capacity failure is explicit. The CLI prints its request UUID before HTTP admission to make uncertain responses recoverable. Metadata progress distinguishes `pending`, `admitted`, `complete` and `failed`; enqueue is never labeled successful source application. Backfill waits durably while another inventory run is active. Typed startup conflicts/capacity outcomes avoid nested transaction exceptions that would roll back their own failure report.

Projection retry resets the selected locked durable state for the normal source-fetching worker. A second quarantine is an explicit failure; a newer current deletion is applied as a tombstone. Notification replay is different: it resolves an existing quarantined inbox receipt, reads only its recorded allowed topic/partition/offset, and requires both matching hash and today's strict notification contract. Arbitrary event payload/topic input is not accepted. Invalid retained bytes remain invalid. Positive tests explicitly use a historical-rejection fixture with bytes that validate under today's contract; they do not claim invalid bytes repair themselves.

The replay consumer uses manual partition assignment, no group subscription and no commits. It checks beginning/end offsets, seeks the exact stored position, and rejects a different returned offset or an empty compacted gap whose consumer position advanced. `expired` requires evidence the offset is below the current beginning; upper-bound truncation/missing records are `offset_unavailable`. An out-of-range race rechecks the lower bound. Individual metadata calls are bounded 2s, polling budget 3s, position calls 1s, close 2s; failures retain pending work with 32s backoff. This uses the [Kafka client 3.9 API](https://kafka.apache.org/39/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html); the broker is the existing pinned 4.1.1 image.

Original quarantine rows, hashes and locations remain intact. Their unique transport offset is not bypassed by inserting a second inbox receipt. Canonical admission, monotonic desired-state update and replay job admission share one PostgreSQL transaction. A crash before commit re-fetches retained bytes; if they have expired, report failure and use a new source backfill to rebuild current state. Historical events cannot be reconstructed from their hashes. A crash after admission resumes observation of durable state. The registry stores only canonical UUID/hash/timestamp; no raw rejected payload or arbitrary exception message is persisted.

Keep event admission identities for the deduplication horizon; do not purge the registry independently of inbox/tombstone retention. Recovery jobs have no runtime DELETE privilege. After exporting evidence, an owner may archive terminal recovery requests older than 30 days during a maintenance window; never remove pending/admitted work. Existing inventory/repair bounds and expiry behavior remain unchanged.

## Verification record

Final clean search suite: `bash scripts/test-search.sh spotless:apply clean verify` passed 42 tests, zero skips, 421/458 branches (91.92%) with the unchanged 85% gate. Log `/tmp/legacy-phase4-feature2-search-final.log`. Heavy verification runs are sequential; source production is unchanged, so its 47-test suite is not redundantly rerun here (CI still gates it). `make local-up` passed the actual V4 upgrade and warm pinned model initialization (`/tmp/legacy-phase4-feature2-local-up.log`). `make local-check` passed readiness, preserved demo identities, live catalog/order/cancellation/stock/tenant/role checks; `make cdc-check` confirmed connector/task running. No source production changes were required.

`python3 scripts/test-real-backfill.py` passed through the actual authenticated maintenance CLI. Run `c3b66a32-4e2e-4c20-bf8f-5d8cc5a8dd9d` restored its owned synthetic point's deliberately negated vector while metadata stayed intact, and restored the authorized current-version search hit. Dot similarity to the original normalized BGE vector was approximately 1.0 (floating-point result 1.0000002126464407). The helper deleted its synthetic product afterward. Evidence: `.local/phase4-evidence/real-model-backfill.json`, `/tmp/legacy-phase4-feature2-real-backfill.log`. This is functional evidence, not throughput/freshness/latency acceptance.

Live grants passed after upgrade and repeated provisioning: event_admissions SELECT/INSERT true, UPDATE/DELETE false; recovery_jobs SELECT/INSERT/UPDATE true, DELETE false; Flyway history all four privileges false. Evidence `/tmp/legacy-phase4-feature2-runtime-grants.log`, `/tmp/legacy-phase4-feature2-reprovision.log`, `/tmp/legacy-phase4-feature2-reprovision-grants.log`; the before/after grant reports are identical. Shell syntax, Python compilation, Compose configuration and `git diff --check` pass.

Coverage cases include real Kafka retained fetch, real broker `deleteRecords` retention floor, hash mismatch, unchanged invalid bytes, canonical collision, and a PostgreSQL trigger/latch proving live receipt admission and replay collide on the same canonical event ID. Broker group offsets remain untouched. Compacted-last-offset and range races use an explicitly mocked consumer position; they are not claimed as a real broker compaction drill. An actual V3→V4 database upgrade verifies only accepted event identities are seeded and runtime UPDATE/DELETE on the registry are denied.

Real PostgreSQL/Qdrant cases cover force replacement of an intact-metadata wrong vector, empty Qdrant recovery through source HTTP with unavailable Kafka, multi-page/restarted source admission, newer deletion after the inventory page, projection retry outcomes, durable request conflict/caps, and rollback after canonical reservation before replay acknowledgement. Existing worker/fence/point repair tests continue to run.

Preserved failed attempts:

- `/tmp/legacy-phase4-feature2-search-first.log`: one new assertion used the old helper that selected product and customer rows sharing a synthetic UUID without aggregate type. Production behavior was correct; the assertion now scopes the product key.
- `/tmp/legacy-phase4-feature2-search-second.log`: one Mockito test attempted to re-stub a throwing method through `when`, executing the old throw during test setup. It now uses `doReturn`; production code was unchanged for this correction.

## Operator commands

```sh
make backfill
bash scripts/local.sh run --rm --no-deps --entrypoint python maintenance /recover.py projection --tenant TENANT_UUID --type product --aggregate PRODUCT_UUID
bash scripts/local.sh run --rm --no-deps --entrypoint python maintenance /recover.py notification --receipt QUARANTINED_RECEIPT_UUID
bash scripts/local.sh run --rm --no-deps --entrypoint python maintenance /recover.py status --request-id UUID
python3 scripts/test-real-backfill.py
```

For an ambiguous admission response, repeat the original kind/target with `--request-id UUID`. For an expired retained event, submit a **new** backfill request; this restores current projections, not historical analytics events. No source database credential is used by the indexer. Remote deployment remains unattempted; no unrelated project resources are touched.

Implementation and evidence were frozen before independent verification. Publication changes only this handoff and the plan; the 16 remaining reviewed feature files retain their verified hashes.


## Independent verification and publication qualification

Independent review of all 18 feature files passed. The independent clean search suite passed all 42 tests with zero failures/errors/skips and 421/458 branches (91.92%). Local smoke, CDC health and runtime privilege checks passed. The actual BGE force-backfill helper passed on its second independent invocation: run `e0b8bcac-6b85-438c-82d7-abd73f385ada` restored an intact-metadata wrong vector and the authorized current-version hit, with cosine 1.000000058220394. Synthetic cleanup passed. The 18-file implementation manifest and 58-file independent manifest were unchanged through verification. Evidence: `/tmp/legacy-phase4-feature2-independent-verification.json` and `/tmp/legacy-phase4-feature2-independent-*` logs. The pre-publication reviewed files are preserved in `/tmp/legacy-phase4-feature2-reviewed-publication.tar.gz`; ignored credentials and generated runtime data are excluded.

The first independent helper invocation returned HTTP 503 on its initial search, **before vector corruption**; cleanup succeeded. Ollama query embedding took 5.274694668 seconds, exceeding the unchanged source's five-second upstream timeout; Qdrant returned HTTP 200. The same authenticated query then returned HTTP 200 in 1.255 seconds and the helper rerun passed. Preserve this failed invocation alongside the passing run.

Read-only inspection found `OLLAMA_KEEP_ALIVE=-1`, initialization `keep_alive=-1`, and the actual pinned BGE model resident at approximately 1.22 GB with no load/unload observed over 40 minutes. Other observed slow embeddings were 13.808 and 5.683 seconds. These observations do not establish a cold-model, CPU or other root cause. No code or configuration was changed to obtain the passing rerun.

**Open performance issue for phases 7/8:** instrument and correlate embedding duration, request concurrency, host resources and source timeout responses; reproduce the resident-model slow requests, determine the cause, then validate any correction against the agreed warm-load and latency targets while retaining failed runs. Functional backfill/replay verification is accepted with this limitation. Search latency, freshness, sustained load and full-project acceptance remain pending. Phase 4 feature 3 (versioned collection generation, validation and alias switching) remains pending.

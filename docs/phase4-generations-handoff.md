# Phase 4 feature 3 — versioned generation rebuild

Implementation branch `feat/index-generations`, based on main `8946aec454518a32fe4940763af4e4be465dbf14` (PR #10 merged). Implementation, independent security/quality review and final v3 verification are complete. Publication is authorized; the feature PR and its exact-head CI remain the publication gate. Phase 4 stays open for the separate maximum-order projection correction below.

## Durable contracts

Index migration V5 registers the existing physical v1 collection with an immutable `legacy_ids` descriptor. Existing v1 IDs, applied versions and tombstones are preserved; migration does not assert physical integrity. New generation IDs include generation UUID, template revision, pinned model revision and aggregate identity/version. Both supported templates use the reviewed BGE-M3 manifest `7907646426070047a77226ac3e684fbbe8410524f7b4a74d02837e43f2146bab`, 1024 dimensions and Cosine distance. V2 adds a deterministic entity-type prefix to the existing non-PII title/text. Query format is explicitly `raw-v1`; unknown models/templates/formats fail closed.

Runtime grants permit only lifecycle/readiness/validation columns of descriptors and status/error columns of switch intents to change. Descriptor identity and intent target/revision are immutable to the runtime role. Runtime still cannot read/write Flyway history or delete audit records. Provisioning repeats these scoped grants without broadening them.

Candidate registration commits before physical setup and before source inventory. Receipt/replay admission holds the shared maintenance fence, reserves the canonical event ID, updates the shared aggregate anchor and durably fans out desired versions to every active/building/validating/retired generation. Identical versions do not reopen a sibling generation's quarantine. Explicit retry affects its selected generation; genuinely newer admitted/current-source versions can wake eligible generations monotonically.

The shared `indexing.state` row remains the aggregate serialization lock and desired-version anchor. Per-generation rows own scheduling, applied versions, retries and quarantine. One generation is processed per bounded 45-second transaction. Active processing alone may mirror compatibility fields and complete inbox receipts; candidate success cannot acknowledge active work. Scheduling orders due work by retry time and age, so freshly admitted active work does not continuously jump ahead of an older candidate backlog. This is not a throughput or starvation-time SLA.

Reconciliation runs and physical repair jobs pin their target generation. Force backfill pins the generation active when admission starts. A completed operation describes that target's admitted snapshot/repair work. Replay/projection-retry observation reads the authoritative current active generation. Rebuild runs force embeddings, then inspect physical points; rollback starts a new source/physical validation run of the retained generation, which continues receiving normal live updates and deletes.

## Cutover and recovery

The activation barrier reads completed validation by its run primary key and checks candidate unapplied/quarantined work with an indexed `EXISTS`. It performs no inventory, physical scroll, repair aggregation or aggregate-wide mirror update under the exclusive fence. It proves validated snapshots and drained **admitted** work, not that Kafka has delivered every committed source change. Later events converge through durable fan-out. Source search rehydration/current authorization/version checks remain mandatory.

Transaction one takes the exclusive fence, verifies contracts/barrier, persists an immutable switch intent and durable read/write gate, and commits. Transaction two reacquires the exclusive fence, inspects the alias, applies a single atomic delete/create alias batch if needed, confirms the actual alias and finalizes the database active descriptor/lifecycles. A crash, timeout or rollback after transaction one leaves the same target gated for inspection/retry. Unknown alias targets keep the gate closed. There are no session-level advisory locks across commits.

Every vector read/write addresses a validated physical collection, never the alias. Search holds a single active descriptor and shared fence across actual model-digest verification, embedding and physical query, checking the alias before/after. Ollama `/api/tags` is inspected around each real embedding call and output vectors must be finite and 1024-dimensional. This trusts the local model server; it is not cryptographic attestation against an adversarial server changing a tag away and back during a call.

Qdrant does not provide a CAS/fencing token for alias actions. An old timed-out request may arrive after a successful newer rollback. Search then fails closed on drift; a durable repair intent restores the **latest database-selected** active target, never adopts the old alias. Physical descriptors prevent embedding with one contract and querying another even between alias checks. Unknown targets are surfaced rather than guessed.

## Complete physical collection loss

Only an explicit Qdrant 404 establishes collection loss; dependency outages do not reset state. A durable recovery operation invalidates old validation checkpoints before setup recreates the physical collection. `collection_ready` means storage exists; a separate durable `recovery_required` marker stays set until forced source inventory, physical validation and admitted-work drain finish. Existing applied/tombstone history is preserved and is never used as proof the recreated collection is populated.

Active collection loss persists a latest-active repair intent and closes reads/admission. Loss during an already pending switch preserves that exact intent and target. Recovery-member workers and recovery-marked reconciliation runs alone may take the shared fence through the gate, after checking durable target membership; ordinary receipt admission remains blocked with Kafka offsets uncommitted. Retained collection loss leaves the current active search available. Failed/expired/capacity-limited recovery keeps `recovery_required` set and cannot silently open the gate. An administrator can submit a new `recover --target UUID` operation to retry with a new checkpoint while retaining the failed operation record.

## Limits and cleanup

The admission cap is two retained managed generation slots, including aborted collections until explicit prune, and 32 immutable descriptor audit identities. Rebuild checks actual `legacy_` collection names as well as retained reservations; leftover physical storage blocks new admission. Repair bounds are 400,000 rows per run and 2,000,000 total, enough to retain bounded two-generation work; capacity exhaustion is explicit, never silent truncation. There are 10,000 generation operation identities and 10,000 switch intent identities. Audit reclamation requires a separate owner archival decision; runtime never deletes these records.

Abort stops candidate membership under the exclusive fence and retains failed/canceled audit evidence. It cannot cancel a pending ambiguous switch. Prune accepts only explicitly selected retired/aborted generations unreferenced by active control, unresolved intent or actual alias; it persists the pruning lifecycle/operation before physical deletion, then inspects absence on retry. Ordinary workers never create collections. Only registered setup creates storage, under the shared fence against concurrent lifecycle changes.

Database locks cannot stop an arbitrarily delayed remote create after its HTTP timeout. An explicit prune can therefore observe absence before that old create arrives. Known pruned descriptors are retained and periodically swept; actual leftover collections block new rebuild admission until removed. Unique immutable names prevent these remnants from becoming active data or being reused. The two-slot bound is a managed admission/reservation bound, not a guarantee that an indefinitely delayed external request can never temporarily create a third physical remnant. Late remote writes can likewise require a subsequent reconciliation; completed scans are not permanent zero-divergence claims.

## Operator commands

All lifecycle commands use the dedicated existing admin credential, not the public search service credential. The CLI prints its request UUID before network I/O; repeat the same command/UUID after ambiguous admission. Reusing it with different kind/target/template is rejected.

```sh
make generation-status
make reindex
bash scripts/local.sh run --rm --no-deps --entrypoint python maintenance /generations.py activate --target GENERATION_UUID
bash scripts/local.sh run --rm --no-deps --entrypoint python maintenance /generations.py rollback --target RETAINED_GENERATION_UUID
bash scripts/local.sh run --rm --no-deps --entrypoint python maintenance /generations.py abort --target CANDIDATE_UUID
bash scripts/local.sh run --rm --no-deps --entrypoint python maintenance /generations.py prune --target RETIRED_OR_ABORTED_UUID
bash scripts/local.sh run --rm --no-deps --entrypoint python maintenance /generations.py recover --target FAILED_RECOVERY_GENERATION_UUID
python3 scripts/test-real-generations.py
```

The real-model helper creates only owned synthetic products, uses the authenticated CLI, verifies template-specific IDs, activation, retained updates/deletes and physical-validation rollback, and cleans its own products. Every attempt writes a uniquely named evidence file, including failures. HTTP search failures are not silently retried. The existing resident-model slow-embedding/503 issue remains open for operations/phase 8; its cause remains unproven. No timeout/keepalive workaround is introduced. Functional smoke does not establish recall, latency, freshness, load, remote deployment or whole-project acceptance.

## Verification record

Latest clean search suite: `bash scripts/test-search.sh spotless:apply clean verify` passed **70 tests**, zero failures/errors/skips, **703/796 branches (88.32%)**, with the unchanged 85% gate and no exclusions. Log: `/tmp/legacy-phase4-feature3-receipt-full.log`. Before the receipt-completion change, the final/ninth implementation suites passed 66 tests at 689/782 branches (88.11%); those logs remain preserved. Heavy suites ran sequentially. Source production is unchanged; its full suite was not redundantly run here (repository CI still gates it).

Real PostgreSQL/Qdrant/Kafka coverage includes legacy V4→V5 point/history/grants, independently durable fan-out, sibling quarantine isolation, a create behind the immutable inventory's UUID position and newer deletion, physical refill after complete collection deletion, failed recovery remaining gated and explicit retry, lost pending-switch target preserving the same intent, retained loss and fresh rollback validation, source/physical repair fairness, actual model-tag drift before/after embedding, descriptor-pinned embedding/query against concurrent switch, and Kafka offsets held while admission is gated. Real Qdrant receives an old HTTP alias request **after its client timed out and a newer rollback completed**; search fails closed and restores the latest database target. Effect-before-ack alias/prune failures also preserve durable intent. Tests do not claim a source commit watermark, arbitrary network fencing or performance acceptance.

Independent security/quality review passed the 25 implementation/test/config/CLI/helper files in `/tmp/legacy-phase4-feature3-review-manifest.json` (manifest SHA-256 `57394d181650938a5adc840d3b7cbebc416d8eadb2e526708a6984cbab073975`). Their hashes remained unchanged after the final suite. Local runtime evidence follows; final v3 verification is recorded below.

Preserved intermediate failures:

- `search-first.log`: one legacy fixture expected its collection to be initially absent after setup became explicit; corrected fixture setup. One metadata-repair assertion also failed without enough diagnostic detail. Its cause remains **unproven**. The test now independently resets each of seven corrupted fields and runs three deterministic repair rounds per field, printing field/job/audit/actual metadata/per-generation state on failure. These cases passed subsequent targeted and clean suites; the original failure is retained, not relabeled as an established timing cause.
- `search-second.log`, `search-third.log`, `search-fourth.log`: test compilation defects (generic assertion type inference and an overbroad diagnostic edit referencing an out-of-scope variable); fixed test code.
- `search-fifth.log`: absent-collection prune exposed Qdrant's boolean-false response for an already absent collection. Prune now inspects existence and resumes idempotently without claiming a failed acknowledgement succeeded.
- `search-seventh.log`: the delayed alias HTTP test expected the narrower transport exception, but Spring wrapped the socket timeout during response decoding. It now checks `RestClientException` with `SocketTimeoutException` root cause.
- `search-eighth.log`: explicit recovery retry was blocked by the existing global gate. Narrow authenticated recovery admission now checks the same affected descriptor and permits one replacement recovery while preserving a pending switch target; ordinary admission remains gated.

All logs above use the `/tmp/legacy-phase4-feature3-` prefix. Failed and passing attempts remain available. `make local-up` passed the real V5 upgrade, pinned model initialization and readiness of every existing service (`/tmp/legacy-phase4-feature3-local-up.log`). `make local-check` passed readiness, preserved demo identities, live catalog/orders/cancellation/stock and tenant/role checks, and confirmed the CDC connector/task running (`/tmp/legacy-phase4-feature3-local-check.log`).

The actual warm BGE lifecycle helper passed on its **first invocation** in **61.063 seconds total**. Generation `55236853-08ea-42b4-bf23-c22607869b6d` used real v2 documents/IDs, activated, received updates/deletion alongside retained v1, rolled back through fresh physical validation, and was explicitly pruned. The authorized current-version positive result and both physical deletion states passed. Owned synthetic product cleanup passed. Evidence: `.local/phase4-evidence/real-model-generations-167f7c36-a6ab-4d95-ac51-b29d14f33085.json`, `/tmp/legacy-phase4-feature3-real-generations-first.log`. This elapsed time describes the complete smoke, not latency/load acceptance. The installation ends on legacy v1 with the v2 descriptor retained as pruned.

An actual `index_app` connection verified descriptor/intent identity columns are not updateable, lifecycle/recovery progress columns are updateable, audit DELETE remains denied, and Flyway privileges are all false. Repeated provisioning passed and normalized before/after permission reports are identical: `/tmp/legacy-phase4-feature3-runtime-grants.log`, `/tmp/legacy-phase4-feature3-reprovision.log`, `/tmp/legacy-phase4-feature3-reprovision-grants.log`. Python compilation, shell syntax and Compose validation also passed. All 25 reviewed implementation hashes remained unchanged through native verification.

Earlier legacy-specific physical smoke helpers target v1; run those while v1 is active. The production reconciliation/backfill APIs resolve and pin the active descriptor, including v2. The new lifecycle smoke explicitly starts and ends on v1. No remote provisioning, other project or source-production changes were made.

Official API contracts used: [Qdrant pinned v1.20.0 OpenAPI](https://github.com/qdrant/qdrant/blob/v1.20.0/docs/redoc/master/openapi.json) (`GET /aliases`, atomic `POST /collections/aliases`, boolean control acknowledgements); [Ollama actual model list](https://docs.ollama.com/api/tags). Point mutations retain the previously verified completed-operation response contract.


### Independent verification failure and narrow fixture correction

The first independent frozen suite failed **one of 66 tests**: `invalidInventoryPagesRollbackCursorAndExpiredSnapshotsAreExplicit` expected a malformed-page exception but `advance()` returned without dispatch. The other 65 passed. Preserve `/tmp/legacy-phase4-feature3-independent-search.log` and `/tmp/legacy-phase4-feature3-independent-first-evidence/` (original Surefire XML and JaCoCo execution data).

The preserved XML reports **-10.25 seconds** for that test. This is strong evidence of backward wall-clock movement. The fixture used `retry_at=now()` and immediately assumed a dispatch; the production scheduler deliberately selects only due work and may return false before contacting HTTP. The original run did not record selected-row eligibility/request counts, so the exact causal row condition is **not proven**. This evidence does not establish the cause of the separate earlier metadata-repair assertion failure.

Root authorized a test-only correction: this specific contract test now sets its run's `retry_at` to `-infinity` before each expected dispatch, verifies phase/due/gate conditions, labels each invalid case and asserts exact HTTP PUT/GET counts. It retains all exception, cursor rollback and zero-repair assertions, and verifies scheduled failure plus expiry behavior. Production scheduler code, HTTP/database timeouts and system clock were not changed. The focused test passed once (one test, zero failures/errors/skips): `/tmp/legacy-phase4-feature3-clock-fixture-focused.log`.

Revision v2 changed only this test and this handoff relative to the original 28-file freeze. Its exact manifest is `/tmp/legacy-phase4-feature3-final-manifest-v2.json`; original manifests/archive and failed evidence remain retained. The v2 independent clean full rerun passed all 66 tests at 88.11% (`/tmp/legacy-phase4-feature3-independent-search-second.log`). The subsequent receipt-completion correction received fresh independent full/native verification below; prior evidence remains preserved.


### Bounded receipt completion after cutover (revision v3)

Static review found a durable completion gap: an inactive candidate could heal a version that the old active generation had quarantined, then become active with no remaining projection work. Existing inbox completion writers ran only on new receipt admission or active projection application, so the original pending receipt could remain pending indefinitely without another event. Vector state was not lost, but the completion audit was wrong.

`ReceiptAcknowledgements` now runs outside cutover. A five-second-budget transaction takes the ordinary shared fence, pins the active generation and locks one durable cursor row with `SKIP LOCKED`. It selects at most **100 logical pending receipt UUIDs**, then separately locks only that selected page. The selected/locked subset joins the pinned generation's primary key and completes receipts whose version is covered by `applied_version`. A newer quarantined desired version does not erase the proof for older applied receipts. Inactive candidate progress cannot acknowledge active receipts. Gates defer the sweep.

The cursor advances to the end of the original page regardless of eligibility or receipt locks, wraps after an empty page, and resets when the active generation changes. Thus old ineligible/locked receipts do not permanently block later eligible ones; random new UUIDs behind the cursor are revisited after wrap. Multiple sweepers coordinate through the cursor row. Cursor and receipt acknowledgements commit together. **The bound is 100 logical receipt IDs and at most 100 acknowledgements per transaction, not a guarantee about physical database rows, I/O or elapsed latency.** The partial pending UUID index and per-generation primary key support the queries; representative `EXPLAIN`/backlog benchmarking remains phase 8 work.

New migration **V6** creates the cursor and partial index; already-applied V5 is unchanged. Runtime receives only cursor SELECT/UPDATE, with no INSERT/DELETE. Provisioning repeats those grants. Tests cover candidate-healed completion without a new event after activation, duplicate replay while the candidate is inactive, 110 older ineligible receipts ahead of an eligible receipt, a new UUID behind the cursor, newer quarantine/future receipt preservation, customer/deletion markers, gate deferral, actual acknowledgement held against an exclusive switch, competing sweepers and a locked page revisited after wrap.

Initial focused acknowledgement tests passed (3 tests, `/tmp/legacy-phase4-feature3-receipt-focused.log`). After tightening page locking and concurrency coverage, the full implementation suite passed **70 tests / 703 of 796 branches (88.32%)**. There were no receipt-fix test failures. No cutover, embedding, timeout or clock configuration was changed. Native V6 deployment/grants and the independent v3 suite/lifecycle smoke passed as recorded below. The original and v2 archives/manifests/evidence are retained; the v3 candidate is `/tmp/legacy-phase4-feature3-final-manifest-v3.json`.


### Final independent verification and publication scope

The frozen 30-file v3 manifest has SHA-256 `9d7b26a5b0338f0d507c6b9103fc6cacb4929afc02745da064b9f1fa285817f2`. Independent verification passed **70 tests**, with zero failures/errors/skips and **703/796 branches (88.32%)**. All 145 inspected source/configuration hashes remained unchanged. Native V6 upgrade, local readiness/business checks and CDC passed. Actual runtime grants before/after reprovision were identical: cursor SELECT/UPDATE only, immutable identity columns protected and Flyway/audit deletion denied. Report: `/tmp/legacy-phase4-feature3-independent-verification-v3.json`.

The independent actual BGE lifecycle passed on its first invocation in **63.047 seconds**: v1 → v2 activation, live updates/deletes in both generations, freshly validated rollback, candidate prune and owned synthetic cleanup. Evidence: `.local/phase4-evidence/real-model-generations-b68163e5-5808-4ee9-bb2d-4669d388dac6.json`. Runtime was restored to ungated legacy v1 with the candidate pruned. This is functional evidence, not a load, recall, latency or remote acceptance result. Original failed attempts and frozen archives remain retained; only this handoff and the plan are updated for publication.

**Phase 4 remains open.** A confirmed source projection bug allows a valid 100-line order with 200-character product names to exceed the legacy 16,000-character document limit. Correct it in a separate PR with an immutable v3 summary/template before phase 5; do not silently change the existing template contract. Resident BGE slow-embedding 503 causality remains unproven and belongs to phases 7/8. The negative-duration inventory test supports a qualified clock/eligibility hypothesis only; the earlier metadata assertion cause remains unproven.

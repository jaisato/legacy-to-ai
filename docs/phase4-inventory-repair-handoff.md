# Phase 4 feature 1 — inventory and physical repair

Base: main `553cc4b6990f752bd8b22a7b33ffd8f419a460d3` (phase 3 PRs #7–#8 merged). Branch `feat/inventory-repair`. One independently runnable feature checkpoint; no commits made by implementation agent. Phase 4 remains in progress: controlled replay, dedicated retention-gap backfill workflow and versioned collection rebuild/alias switch are not implemented here.

## Reviewable files

- Source boundary: `InventoryService`, `InventoryController`, `InternalProjectionSecurity`, source V5 migration/application settings and `InventoryTest`.
- Indexer: `Reconciliation`, `ReconciliationController`, `MaintenanceFence`, `IndexWorker`, `SourceClient`, `VectorIndex`, index V3 migration/application settings, `IndexIntegrationTest`, `MaintenanceContractTest` and explicit provisioning grants.
- Operations: `scripts/reconcile.py`, `scripts/test-real-repair.py`, bootstrap/local scripts, Makefile, Compose source/search settings, README, plan status and Python bytecode ignore rule.

## Contracts and limits

Source inventory materializes one SQL `INSERT SELECT UNION ALL` MVCC snapshot, metadata only. Ordinal keyset pages bind to the run UUID; the page transaction uses repeatable read so concurrent expiry cleanup cannot produce a false empty page. Max 100,000 aggregates, 16 active snapshots, 24-hour expiry, 10,000 retained audit IDs. Expired item rows may be removed, but source run IDs remain to prevent silently reconstructing a different snapshot behind an old cursor. Customer entries are no-index markers, with no names/emails/text. Product/customer soft deletes remain in the inventory; orders have no deletion field.

The index run and page cursor are durable; admitted repair rows and page advancement share one transaction. Repairs do not depend on inbox de-duplication. Normal indexing and inventory repair acquire a shared maintenance fence before the same aggregate state row lock. Physical point cleanup uses an exclusive fence for one bounded job and refetches the point/source under the state lock before deleting. Missing state is inserted before locking. Explicit source 404 alone means absence; malformed/empty HTTP successes and dependency errors preserve pending work. Qdrant mutation responses must confirm `ok`/`completed`; optional nullable operation IDs follow the pinned v1.20.0 OpenAPI uint64 schema. Cursor and queue acknowledgements occur only after effects succeed; uncertain remote success remains safely retryable.

Expected physical points are retrieved, not inferred from applied state. Payload includes content hash and template revision. Physical scroll supports opaque UUID/numeric IDs, does not store arbitrary payload, and cleans stale/orphan/malformed points by bounded version filters or exact IDs. Future-version points remain untouched and appear as `future_preserved` in audit outcomes. Customers never embed. Version/tombstone history is preserved.

A completed run means its admitted snapshot and physical scan work completed. It is not a Kafka/source watermark or proof that a moving physical scan observed every concurrent/late remote write. Repeat after writes settle. Metadata/dimension checks cannot detect a finite same-dimensional wrong vector with intact metadata; re-embedding/rebuild is required for that case. No generation/model migration, alias cutover, arbitrary model selection or SLA is claimed.

Index storage bounds: 10,000 runs, 200,000 repairs per run, 1,000,000 total repairs. Capacity exhaustion is explicit. Runtime roles cannot delete index audits or read/write Flyway history. After exporting audit evidence and stopping search, a migration/owner operator can archive completed repair rows and terminal runs older than 30 days; never delete pending work. Example in the `legacy_index` database using the owner credential:

```sql
BEGIN;
DELETE FROM indexing.repairs r USING indexing.reconcile_runs j
WHERE r.run_id=j.id AND r.status='done'
  AND j.phase IN ('complete','expired','capacity_exceeded')
  AND j.created_at < now()-interval '30 days';
DELETE FROM indexing.reconcile_runs j
WHERE j.phase IN ('complete','expired','capacity_exceeded')
  AND j.created_at < now()-interval '30 days'
  AND NOT EXISTS (SELECT 1 FROM indexing.repairs r WHERE r.run_id=j.id);
COMMIT;
```

Do not purge source inventory run IDs: an explicit source retention/epoch design is needed before exceeding its audit-ID limit. The index archive SQL is an operator procedure, not a claimed exercised archive drill.

## Verification

Heavy suites ran sequentially.

- `bash scripts/test.sh spotless:apply clean verify -Dcdc.tests=true`: 47 tests, zero skips, 193/210 branches (91.90%). `/tmp/legacy-phase4-source-final.log`.
- `bash scripts/test-search.sh spotless:apply clean verify`: 29 tests, zero skips, 304/336 branches (90.48%). `/tmp/legacy-phase4-search-final.log`.
- Source cases: multiple immutable pages across create/delete, an insertion before the original ordering cursor, next snapshot seeing the new entity/current tombstone, idempotent materialization, explicit expiry/size/count bounds, dedicated credential rejection, and encoded URI admin/service boundary checks.
- Real PostgreSQL/Qdrant cases: lost point, corrupt identity/hash/model/template/owner metadata, stale/orphan/malformed/future points, numeric multi-page physical scan and restart, durable cursor/queue retries, empty success preservation, malformed inventory response rollback, storage caps, two workers, and latch-controlled repair while a newer deletion notification is visibly blocked on the state row in `pg_stat_activity`. After release the newer tombstone wins; a subsequently injected late stale point is removed. This does not claim exhaustive distributed timing coverage.
- A proxy forwards actual Qdrant writes and corrupts their HTTP-200 acknowledgement bodies. Upsert, bounded delete and exact-ID delete reject malformed/error/noncompleted/out-of-range responses and preserve durable repair; absent/null operation IDs remain valid per the upstream schema.
- Bootstrap executed twice with before/after secret hashes checked in memory: all existing secrets preserved, distinct admin token added. `bash -n` and Compose config validation pass. No credentials were printed.

First failed attempts are retained: `/tmp/legacy-phase4-search-first.log` passed 19 tests but failed the unchanged 85% coverage gate at 80%; meaningful response/auth/concurrency tests were added. `/tmp/legacy-phase4-source-first.log` failed two new test fixtures because runtime credentials correctly lack TRUNCATE; fixtures now use existing DELETE privileges, with no privilege broadening. Subsequent source/search suites passed. Intermediate passing logs: `source-second`, `search-second`, `search-third` under the same `/tmp/legacy-phase4-` prefix.

## Local operator commands

```sh
make bootstrap
make local-up
make reconcile
bash scripts/local.sh run --rm --no-deps maintenance --run-id UUID --wait-seconds 600
python3 scripts/test-real-repair.py
```

The one-off maintenance profile is not part of ordinary local startup. Its credential is separate from the public search service credential. The real-model helper mutates only its own synthetic product and its exact physical point, then removes its product; it requires existing demo credentials and the already initialized BGE cache. Remote deployment remains unattempted and requires access.

Local rebuild passed (`make local-up`, `/tmp/legacy-phase4-local-up.log`), including source V5/index V3 migrations and warm pinned BGE initialization. `python3 scripts/test-real-repair.py` passed: run `ee66c42a-5b56-4edc-9e9e-508e740f1289` restored the exact removed physical point and the authorized current-version hit; its synthetic product was deleted afterward. Evidence: `.local/phase4-evidence/real-model-repair.json`, `/tmp/legacy-phase4-real-repair.log`. This exercised the actual maintenance CLI, not a direct database test shortcut.

Live runtime grants checked after upgrade: `index_app` SELECT/INSERT/UPDATE/DELETE on `indexing.flyway_schema_history` all false; inbox/state/reconcile_runs/repairs SELECT/INSERT/UPDATE true and DELETE false. `/tmp/legacy-phase4-runtime-grants.log`. An initial read-only introspection used the test fixture's `public` history schema and returned relation-not-found; corrected to the production `indexing` schema without changing grants.

Production/test implementation remained frozen through independent verification. The independent source suite passed all 47 tests with 91.90% branch coverage; the search suite passed all 29 tests with 90.48% branch coverage, with no failures or skips. Logs: `/tmp/legacy-phase4-independent-source.log` and `/tmp/legacy-phase4-independent-search.log`. Independent `local-check` and `cdc-check` passed, and the actual BGE maintenance CLI restored a lost physical point and the authorized current-version hit (run `5355f664-2fb0-42ba-b806-9288c4390907`); logs use the same prefix with `local-check`, `cdc-check` and `real-repair` suffixes.

Before publication, all 28 reviewed file hashes and all 124 independent-verification file hashes matched. A frozen archive of the 28 reviewed files was retained at `/tmp/legacy-phase4-frozen-reviewed.tar.gz`; ignored credentials, local state and generated artifacts are excluded. Only this handoff and the plan status were updated afterward to record verification. Publication proceeds as one feature PR against main, with exact-head CI required before merge. Phase 4 remains open for replay, retention-gap backfill and versioned collection rebuild.

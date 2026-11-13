# Phase 2 implementation handoff

Implementation was reviewed on `feat/cdc`, based on phase 1 merge `dcfdf12`.
Publication separates infrastructure from contracts and recovery verification.

Feature 1: Compose Kafka/Connect infrastructure, CDC database provisioning,
connector/topic bootstrap, local secret isolation and diagnostics, CDC operations
 documentation. Existing source Java code is unchanged.

Feature 2: Testcontainers Kafka and Kafka client test dependencies; shared-template
real HTTP CDC/snapshot/restart test, executable schema compatibility/format tests,
explicit `make test-cdc` and dedicated CI job. Both features must be verified
independently during publication. Preserve the full reviewed source before staging.

At the initial handoff verification was still in progress. Final evidence appears
below; a healthy Connect REST endpoint alone does not establish readiness.

Failed attempts retained outside Git: initial POM override in
`/tmp/legacy-cdc-up.log`; Kafka named-volume ownership failure in
`/tmp/legacy-cdc-up2.log`; integration discovery of the invalid timestamptz/INT64
SMT timestamp mapping in `/tmp/legacy-cdc-tests-real2.log`. Corrections use managed
test dependency versions, an explicit scoped volume ownership init, and default
Debezium Kafka timestamp plus business timestamp in the payload.

Additional failure evidence (retained, not overwritten):
- `/tmp/legacy-cdc-tests-real1.log`: Testcontainers image digest compatibility
  declaration; corrected to explicitly name the official compatible Kafka image.
- `/tmp/legacy-cdc-tests-real3.log`: test harness stale dynamically allocated
  Connect port after restart; corrected fresh Docker inspection.
- `/tmp/legacy-cdc-tests-real4.log` and `real4-connect.log`: broker recovery
  exposed task shutdown races. The first attempted CONNECT_-prefixed timeout was
  ineffective because the official Debezium entrypoint overwrites it from
  `SHUTDOWN_TIMEOUT` (default 10000 ms).
- `/tmp/legacy-cdc-test-final.log`: 38 passing, one missing final broker-outage
  event. `/tmp/legacy-cdc-test-final2.log`: 39 passing but worker logs still showed
  a graceful task-stop failure; this green run did not establish a correction.
  Compose and the test now set `SHUTDOWN_TIMEOUT=60000`, assert the generated
  worker property and reject graceful-stop failure in the worker log.

Final-image startup and commerce/CDC smoke passed before the timeout correction
(`/tmp/legacy-cdc-up-final.log`, `/tmp/legacy-cdc-smoke-final.log`). The fresh final
configuration run after that correction passed, as recorded below.

Application independence is demonstrated in `/tmp/legacy-cdc-source-outage.log`:
Kafka stopped, source application stopped and started through ordinary Compose
including dependencies, readiness UP, all commerce HTTP smoke checks passed.
Kafka was restored by an EXIT trap and a read-only connector/task status check
passed (`/tmp/legacy-cdc-post-outage-check.log`). No other stack was touched.

Final implementation evidence (2026-11-13; source ready for independent review):
- `make test-cdc`: **39 tests, zero failures/errors/skips**, branch coverage
  **94.64% (106 covered / 112 branches)**; unchanged 85% gate, no exclusions.
  `/tmp/legacy-cdc-test-final3.log`, total 1m26s. Real CDC scenario 68.65s,
  snapshot plus live HTTP create/update/delete, key/headers/schema/order,
  Connect/consumer/Kafka restart recovery; effective worker timeout asserted.
- Final configuration `make local-up` passed with image build and explicit
  connector registration: `/tmp/legacy-cdc-up-verified.log`.
- `make local-check` passed commerce/tenancy/roles smoke and task RUNNING:
  `/tmp/legacy-cdc-smoke-verified.log`.
- Actual live generated property verified as
  `task.shutdown.graceful.timeout.ms=60000`:
  `/tmp/legacy-cdc-effective-config.log`.
- The suite now preserves redacted infrastructure logs and status under ignored
  `.local/cdc-test-evidence/`; no credentials or generated diagnostic logs are
  committed. Failed and misleading-green prior attempts remain above.

No remote resources or production deployment were attempted. Independent review and verification passed. Infrastructure and contracts/recovery
are published as separate feature PRs; merging remains gated on their CI.

Publication cold-start correction: the publisher twice reproduced registration
PUT success followed by a transient status failure (exit 22); the immediately
following status request returned RUNNING. Evidence:
`/tmp/legacy-cdc-infra-smoke-repro.log` and private diagnostic files
`/tmp/legacy-cdc-infra-failed-status.log`,
`/tmp/legacy-cdc-infra-failed-connect.log`.

The registration poll now explicitly tolerates HTTP 404/503 and transport
failures within its original 120-second deadline, caps each request to remaining
time and rejects other HTTP errors. Diagnostic `check` performs exactly one GET
and fails immediately if unavailable/unready. No connector mutation is performed
by diagnostics. Six real local HTTP fixture tests passed in
`/tmp/legacy-cdc-registration-fixture.log`; CI runs them before cold-stack smoke.
The publisher is repeating clean cold-stack validation before publication.

# Phase 3 handoff — incremental semantic index

Base: `ca329d2a19aa5b536e9548d3c4107811d655e964` (phase 2 PRs #5–#6 merged). Working branch: `feat/incremental-index`. Changes await independent review and publication; no completion claim for phases 4–10.

## Reviewable feature groups

1. Source boundary: `src/**/projection`, `ProjectionTest`, source application properties and shop/search templates. Dedicated stateless internal service credential; public search derives tenant/role/customer identity server-side, filters candidates then rehydrates through existing domain authorization and exact current versions. No rejected candidate IDs, counts or scores reach users. Core startup does not require search/Kafka/AI.
2. Index service and local deployment: `services/search`, `docker/index`, `docker/models`, Compose search/GPU configuration, startup/testing scripts, workflows and README. Separate Java 21 / Boot 3.5.16 / Spring AI 1.1.8 Maven build and index database/roles. Runtime only uses actual Ollama embeddings; HTTP model fixtures exist exclusively in test sources. V2 removes runtime access to Flyway history; provisioning revokes default grants and grants only required inbox/state tables, so reprovisioning cannot restore history access.

## Correctness boundaries

Kafka `legacy-vector-v1` starts from earliest available topic offsets. PostgreSQL inbox persists receipt before broker commit. Duplicate receipts and lower versions cannot regress desired/applied versions. A database outage leaves offsets uncommitted; the consumer reconnects and retries. A row lock with `SKIP LOCKED` serializes processing for each aggregate across workers. Network calls have finite connect/read timeouts. Transient dependency failures remain pending with capped 32-second backoff, including after five failures and across restarts. Only explicit per-record source/embedding contract failures quarantine after five attempts; a newer source event resets attempts. No failed receipt is silently committed.

Products and non-PII order projections come only from the authenticated source HTTP API. Customer notifications are explicitly recognized as no-index tombstones without fetching or embedding customer PII. Qdrant stores only tenant/entity/version/model/owner metadata and vectors, not source text. Collection identity includes the BGE manifest revision and projection version; initialization validates 1024/Cosine. Spring AI 1.1 Ollama embedding API is used; native Qdrant REST operations implement version-specific deterministic point IDs and bounded deletes (the Spring AI Qdrant gRPC vector-store wrapper is not used).

A Qdrant success followed by PostgreSQL rollback replays safely. An uncertain network write can finish late: version-specific IDs prevent it overwriting a newer point. A late old point may physically remain until phase 4 reconciliation, but mandatory source authorization/existence/version checks prevent visible stale or deleted results. Candidates must match tenant/model and, for customer users, product-or-owner filters. Source rechecks active identity after the network wait. Index lag may omit a valid new result; it never authorizes an obsolete one. Phase 4 will add repair queues and full inventory reconciliation.

Bootstrap reuses the phase 2 frozen outbox snapshot and Kafka earliest offsets; there is no independent moving-table scan. Retention gaps, lost index storage, full reindex and controlled replay beyond retained events remain phase 4 work. Generation/Qwen and MCP remain phase 6.

The JDBC pool uses connect=3s, socket read=10s and cancellation=3s. PostgreSQL statements are capped at 5s, lock waits at 3s, idle transactions at 60s; application transactions have 45s budgets to accommodate bounded HTTP calls while holding an aggregate lock. `DatabaseBoundsTest` loads the production YAML and verifies a held row lock, a slow SQL statement, and an established read stall with server/query timers disabled. Driver parameter units follow the [official pgJDBC documentation](https://jdbc.postgresql.org/documentation/use/).

## Verification and evidence

- Independent source verification: `make test-cdc`, 44 passing tests, no skips, 173/190 branches (91.05%). Log `/tmp/legacy-phase3-independent-cdc.log`.
- Service: `bash scripts/test-search.sh spotless:apply clean verify`, 15 passing tests, 124/136 branches (91.18%); unchanged 85% minimum, no coverage exclusions. Log `/tmp/legacy-phase3-search-final-verify.log`. Real PostgreSQL, Kafka and pinned Qdrant; actual Spring AI Ollama client against deterministic test-only HTTP responses. Cases cover tenant/owner filtering, versions/deletes, invalid contracts/collisions, retry/quarantine, consumer replay/DB outage and crash after vector write before database acknowledgement.
- Real CPU model initializer: exact manifest `7907646426070047a77226ac3e684fbbe8410524f7b4a74d02837e43f2146bab`, 1024 dimensions, cold call 5.36 seconds; repeated initializer and database provisioning passed. Six initializer contract tests pass. Evidence under `.local/phase3-evidence/` (ignored local logs, no credentials).
- Full Compose startup passed after fixing a reproduced `docker/cdc/topics.sh` SIGPIPE: `grep -q` could close a pipe before `printf` finished large topic configuration output under `pipefail`. Contract checks now consume their input fully. Final startup with JDBC/retry fixes passed (`/tmp/legacy-phase3-local-up-final.log`): database, source, Kafka/Connect, Qdrant, Ollama and search healthy.
- Actual CPU search runs: first run three synthetic semantic queries ranked their intended product first; create visibility 2.605/1.927/1.782s and update visibility 1.854s. Tenant isolation, exact current versions and immediate delete suppression passed. `.local/phase3-evidence/real-model-search.json`, `/tmp/legacy-phase3-real-model-search.log`. Final rebuilt run also passed all checks: create visibility 1.540/1.070/1.733s, update 0.989s, three intended rank-one results (`/tmp/legacy-phase3-real-model-final.log`). These measurements are smoke evidence, not latency percentiles or phase 8 quality claims.

- Independent verifier repeated the 15 service tests and real model check: three intended rank-one hits, create visibility 1.230/1.893/1.131s, update 0.926s; tenant/version/delete checks passed. With only search stopped, search returned503 while source products/readiness stayed200; search restarted healthy.
- Existing index upgrade to V2 and repeated provisioning passed. Runtime history SELECT/INSERT/UPDATE/DELETE privileges are all false, required inbox/state read/write permissions remain, DELETE is false. Logs `/tmp/legacy-phase3-history-migrate.log`, `/tmp/legacy-phase3-history-reprovision.log`, `/tmp/legacy-phase3-history-permissions.log`. Independent fresh PostgreSQL provisioning → actual search image V1+V2 migration → repeated provisioning also passed the same permission checks; temporary resources removed. Log `/tmp/legacy-phase3-independent-fresh-db.log`.

During publication validation, the original held-lock assertion failed because pgJDBC reported SQLSTATE `08006` with `SocketTimeoutException`, then rollback on the disconnected connection raised `TransactionSystemException`, masking the original error (`/tmp/legacy-phase3-publish-search-tests.log`). The unchanged sequential suite subsequently passed (`/tmp/legacy-phase3-publish-search-sequential.log`). A cold model startup overlapped the failed run, but the evidence does not establish CPU scheduling as the cause. The focused test correction verifies effective session limits, accepts only the exact `55P03` lock timeout within 8s or `08006` socket timeout within 15s, and proves rollback of an audit insert, independent NOWAIT lock acquisition, and no remaining transaction on the tested backend PID. No production code changed. Focused test passed (`/tmp/legacy-phase3-bounds-focused.log`); final full clean suite passed 15 tests with the unchanged 91.18% branch coverage (`/tmp/legacy-phase3-bounds-full.log`).

CI now runs feature changes through pull-request events and main through push events, avoiding duplicate feature-branch push jobs. The explicit real-model workflow remains manual.

Tests are synthetic integration evidence, not business-document acceptance or sustained-load results. Phase 8 targets are not claimed. GPU configuration parses but GPU execution has not been tested. Hetzner/Cloudflare deployment has not been attempted; access remains unavailable.

## Remaining phases

4. Inventory/reconciliation, quarantine replay, backfill and versioned collection alias switch.
5. Go analytics consumer, durable staging and Iceberg publisher with uncertain-commit recovery.
6. Assistant, cited answers/abstention, read-only MCP tools and expanded UI.
7. OTel, dashboards, freshness/error/resource metrics, alerts and runbooks.
8. Multilingual evaluations, load/chaos tests and reproducible acceptance gates.
9. Hetzner/Cloudflare hardening/deployment and backup/restore/rollback drills (requires access).
10. Portfolio documentation/demo, measured results and immutable release candidate.

# Approved implementation plan — Legacy to AI

Approved 2026-11-13. This is a new private repository (`jaisato/legacy-to-ai`) in `/home/jasato/projects/legacy-to-ai`, independent of enterprise-hybrid-rag. Never modify other stacks or their volumes. Each feature is implemented on a branch and reviewed/tested before merging. Status must reflect evidence, not scaffolding.

## Goal and architecture

Demonstrate incremental semantic search and a read-only assistant over a Spring commerce monolith without dual writes. Primary demo: modify a product/order, observe propagation, stop a consumer, recover without data loss, then delete and replay without resurrection.

Three aggregates: customers, products, orders. Order lines snapshot purchase names/prices; later product changes do not rewrite history. Include catalog, order creation/state changes, search, assistant and synchronization UI. Exclude real payments/logistics, personalization and autonomous writes. Synthetic seeded data only; Spanish UI, es/ca/en evaluations.

Java 21, Spring Boot 3.5 and Spring AI 1.1; Spring MVC/Thymeleaf UI; PostgreSQL 17 with Flyway as the source. Debezium/Connect captures insert-only outbox from WAL, Kafka KRaft distributes by tenant/type/id key. Separate Spring AI indexing/search service uses local BGE-M3 and Qdrant. Go consumer validates and durably stages analytics; Dagster/PyIceberg publishes microbatches to Iceberg REST catalog/S3-compatible storage. OTel/Prometheus/Grafana show latency/errors/resources; cloudflared provides remote ingress. All exact versions, dependencies, model manifests and images are pinned and verified at implementation.

## Contracts and invariants

Business mutation + outbox insert share one PostgreSQL transaction. Events contain event_id, tenant_id, aggregate_type/id/version, event_type, schema_version, occurred_at and trace context. Version monotonic per aggregate; Kafka key includes tenant/type/id. JSON Schema contract in Git, compatibility CI. At-least-once delivery with idempotent effects, never claim end-to-end exactly-once. Outbox cleanup follows documented retention.

Events notify the indexer to fetch current projections via authenticated internal source API, not source tables. Persist inbox receipt before Kafka offset commit. Track desired/applied version, content hash, failures and pending work. Serialize all writes per aggregate, including repair; bounded retries/backoff, quarantine permanent errors, admin replay. Deterministic Qdrant point IDs; durable tombstones prevent stale resurrection. Retrying after Qdrant write but before local acknowledgement is safe. Version embedding models/projection templates; rebuild a collection and atomically switch alias after validation.

Search uses vector candidates, then verifies source permissions/existence/version before output. A lagging index may omit a new hit but must not present obsolete data as current. Return references to entity/version. Prices, stock and order status come from current source, never generated guesses. Abstain without evidence. Disable semantic generation caching for transaction queries.

Analytics: Go staging unique by event_id; Dagster/PyIceberg publishes stable batch IDs and records snapshot result. Resolve uncertain commits before retrying. Reconcile logical unique events/counts/amounts against source; distinguish current-state deletion from physical removal in old snapshots. Exclude direct customer PII from embeddings, analytics events and traces.

REST /api/v1 for customers/products/orders/search/assistant. Writes require idempotency and optimistic version checks (409 conflicts). Internal projection/version/tombstone inventory API authenticated. MCP read-only tools: search_products, get_product, get_order, list_my_orders, using same authorization services as REST. Roles admin/operator/customer; customers see own orders; two tenants prove isolation. Assistant has no admin credential or mutation tools.

## Phases and feature PRs

| Phase | Feature PRs | Exit evidence | Status |
|---|---|---|---|
| 0 Foundation | Structure/contracts; Docker/CI | real PostgreSQL tests, isolated clean clone and GitHub CI passed; PR #1 merged | complete |
| 1 Monolith | Identity/permissions; catalog/customers; orders/outbox | 35 real PostgreSQL tests and independent review passed; PRs #2–#4 merged | complete |
| 2 CDC | Debezium/Kafka; contracts/recovery | create/update/delete ordering and restart recovery | 39 real PostgreSQL/Kafka/Connect tests and independent review passed; PRs #5–#6 merged |
| 3 Incremental index | Embeddings/Qdrant; idempotency/deletion | real model search; duplicates/stale/restart convergence | complete; PRs #7–#8 merged with independent review and CI, real BGE smoke passed |
| 4 Reconciliation | Inventory/repair; backfill/reindex | missing/stale/extra correction under concurrent writes | complete: PRs #9–#12 merged; bounded v3/V7 correction passes 48 source and 83 search tests, isolated actual-BGE domain boundaries, live upgrade/idempotence, repair/backfill and Qdrant restart. See [handoff](phase4-bounded-projections-handoff.md). Corrective PR CI passed; performance acceptance remains in phases 7/8 |
| 5 Analytics | Go consumer; Iceberg publisher | queryable facts, replay/uncertain commit recovery | complete in this revision: PRs #13–#16 merged; native Dagster/Polaris/S3 publication and independent DuckDB reads verified with 403 unique events and an exact 75-entity source baseline. Nine lake fault tests and full analytical restart passed; PR #16 merged after CI and native verification. See [phase 5 implementation record](phase5-analytics.md) |
| 6 AI experience | Search/assistant; MCP/UI | authorized cited answers, abstention, read-only tools | implemented; [functional verification](phase6-assistant.md) |
| 7 Operations | OTel/dashboards; alerts/runbooks | end-to-end traces, freshness, errors/resources/cost | native tracing, scraping and alert rules verified. See [operations](phase7-operations.md). Cost depends on the production provider and performance is measured in phase 8 |
| 8 Acceptance | Evals; load/chaos | reproducible passing thresholds with failed attempts retained | corpus, full fixture and short diagnostics implemented. Initial acceptance fails assistant and freshness targets. See [acceptance evidence](phase8-acceptance.md) |
| 9 Production | Hardening/deploy; backup/rollback | Hetzner/Cloudflare service, restore and rollback drill | immutable Compose and Access preflight verified locally. VPS deployment, qualified images, credentials and remote rollback remain pending |
| 10 Portfolio | Documentation/demo/release | README/ADRs/video/metrics/immutable candidate | native demo, ADRs and local SBOM/audit evidence available. Release publication is pending. See [portfolio](phase10-portfolio.md) |

First useful release: phases 0–3. Full completion includes all phases. Estimated 120–180 hours, not a completion promise.

## Tests and acceptance

Unit domain/authorization/projections/contracts; real PostgreSQL/Kafka/Debezium/Qdrant via Testcontainers; browser catalog/order/search/assistant/isolation; MCP contract/auth/object-access. Deterministic CI substitutes models; real-model workflow gates candidate publication. Own-code branch coverage of 85% minimum once business logic introduced; integration failures matter independently.

Fault cases: transaction rollback; duplicate/late event; crash after vector write; Connect/consumer/broker restart; two-consumer rebalance; Qdrant/embedding outage with bounded backlog/recovery; invalid event quarantine; deletion+replay; repair+concurrent mutation; uncertain Iceberg commit; lost replication slot/insufficient retention requiring explicit resnapshot/backfill; prompt injection/cross-tenant access; restore source and rebuild projections.

Dataset: two tenants, 1,000 customers, 10,000 products and 50,000 orders, generated with a fixed seed. The golden set contains 150 queries: 90 search, 30 transactional and 30 negative/security cases across Spanish, Catalan and English. Freeze the development/acceptance split before tuning.

Acceptance targets must be measured, never assumed:

- Source-to-index freshness: p95 below 5 seconds at 5 changes/second for 30 minutes with warm models.
- Zero lost confirmed events, residual divergences, unauthorized results or deleted results.
- Recall@10 of at least 0.90; structured transaction fields must be 100% correct.
- Negative-case abstention of at least 95%, with zero data leaks.
- Analytics freshness: p95 below 60 seconds.
- Recovery from a five-minute outage within ten minutes at nominal load.

Also measure cold start, a five-minute spike at 20 changes/second, assistant latency, RAM, CPU, VRAM and cost. Retain failed runs and record the hardware used.

## Docker and deployment

Use native Docker Engine and Compose on WSL2 and Linux. Promote the same application images by digest. Maintain a common Compose base with local, GPU and production overrides. Local generation uses Ollama; production generation uses a configurable InferaGate/OpenAI-compatible endpoint. BGE-M3 embeddings run locally in both environments.

Commands to deliver: `local-up`, `seed`, `local-check`, `test`, `eval`, `chaos`, `reconcile`, `reindex`, `deploy`, `backup`, `restore-check` and `rollback`. Startup steps are idempotent; ordinary commands preserve volumes.

The deployment target is `legacy-ai.jasato.com` on Hetzner through Cloudflare Tunnel and Access, with independent application authorization. The initial sizing reference is 8 vCPU, 32 GB RAM and 160 GB SSD; validate it through measurement. A single Kafka broker does not provide high availability. Do not publish internal service ports. Apply resource limits, health checks, unprivileged processes and secrets outside Git. Candidate publication requires real-model tests, an SBOM, dependency auditing, private GHCR images identified by SHA/digest and a version manifest.

Encrypt backups, keep key custody separate and store a copy outside the VPS. Include PostgreSQL, Iceberg catalog/files, Connect configuration and the Qdrant reconstruction procedure. Test actual restoration and rollback. Coordinate outbox, Kafka, tombstone and backup retention; do not claim immediate physical erasure across historical storage.

Remote inputs required: VPS address and SSH access; scoped Hetzner/Cloudflare credentials if provisioning is needed; GHCR read access; model endpoint/key; backup destination; spending limit. Do not purchase resources without a defined budget. Prepared remote configuration does not mean a remote deployment exists.

Closure requires verified local and remote installations, quality/load/chaos reports, a restoration drill, a demo video showing updates/failure/recovery/deletion, and a README describing measured results and limitations. Each phase remains pending until its evidence exists.


Phase 7/8 performance follow-up from phase 4 backfill verification: an initial search returned 503 before any vector corruption when Ollama embedding took 5.2747 seconds against the unchanged five-second source upstream timeout; Qdrant returned 200. A repeat query took 1.255 seconds and the real-model backfill helper then passed. The pinned BGE model was resident with infinite keep-alive; cold-model/CPU causes are unproven. Instrument and reproduce slow resident-model embeddings (also observed at 13.808 and 5.683 seconds), establish the cause and verify corrections under the agreed load targets. Functional feature verification does not satisfy broader performance acceptance. See [the qualified verification record](phase4-backfill-replay-handoff.md#independent-verification-and-publication-qualification).

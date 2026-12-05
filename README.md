# Legacy to AI

Portfolio project: a Spring commerce monolith with transactional outbox,
CDC-driven incremental semantic search and transactional analytical projections.

Phases 0–2 provide the commerce source, permissions, outbox, Kafka and Debezium.
Phase 3 adds a separate Spring AI search/index service, Qdrant and local BGE-M3
embeddings. Its integration and release evidence is tracked in the
[phase 3 handoff](docs/phase3-handoff.md); the presence of these components does
not establish the phase 8 acceptance targets. Phase 4 adds index repair/rebuild;
phase 5 adds typed analytical events, durable Go ingestion, Dagster, Polaris,
S3/Iceberg and independent DuckDB queries. Phase 6 adds a source-grounded
assistant, read-only MCP tools and a Spanish UI with entity synchronization status.
Remote deployment remains a subsequent phase. See the
[approved plan](docs/plan.md), [domain/API contract](docs/domain.md) and
[CDC operations](docs/cdc.md).

Assistant usage and verification: [phase 6 runbook](docs/phase6-assistant.md).
The local generation model downloads approximately 4.7 GB once and has an 8 GiB
container memory limit, in addition to the existing stack. It runs separately from
BGE-M3. The assistant is available at `/shop/assistant` after login.

Operations telemetry is available with `make ops-up`. See the
[operations runbook](docs/phase7-operations.md) for Grafana, trace checks
and alert procedures.

The [portfolio runbook](docs/phase10-portfolio.md) shows how to reproduce the
native recovery demo and inspect candidate SBOMs and audit results.

## Native Docker

Requires Docker Engine and Compose on Linux x86_64 or WSL2 x86_64. Application builds and Java
tests run in containers; host Java and Maven are unnecessary. Host Python 3
(standard library only) handles bootstrap, reconciliation and verification.

```sh
make local-up
make seed
make local-check
make test-real-model
```

`make local-up` starts the complete CPU stack. Bootstrap creates private random
credentials in `.env.local`; provisioning and migrations support existing volumes.
The first start downloads the reviewed BGE-M3 model into this project's own
`legacy-to-ai_ollama-models` volume. Initialization verifies its manifest and a real
1024-dimensional embedding before the search service starts. Startup waits for
service readiness and fails on an initialization or health failure. Allow time
for the initial model download; subsequent starts reuse the model.

Open http://localhost:18081/shop and use a generated demo account from the private
`.local/credentials/demo.json` file. Browser login uses its username/password; API
calls use its token. Search is available at `/search` and `/api/v1/search?q=...`.
`make renew-demo` refreshes the one-hour tokens without changing users. Do not
publish the credential file.

For the commerce source and CDC without loading AI services, run
`make local-core-up`. The source application's startup does not depend on Kafka,
Ollama, Qdrant or the search service; AI unavailability does not prevent commerce
operations. The complete-stack command deliberately checks the additional services.

CPU is the default. On a host with an NVIDIA GPU and a working NVIDIA Container
Toolkit, opt into the GPU override:

```sh
LOCAL_ACCELERATOR=gpu make local-up
```

The override requests one NVIDIA GPU for Ollama. Hardware availability must be
verified on the target host; CPU validation does not establish GPU compatibility.
Only the source web port is published locally. Kafka, search, Qdrant and Ollama
remain on the project's Docker network. Its named volumes are separate from other
projects. `make local-down` stops this stack and preserves its data. The local
wrapper isolates configuration from inherited shell secrets and project names.

## Incremental search and verification

The index service uses its own `legacy_index` PostgreSQL database. Provisioning
creates a migration role and an `index_app` runtime role with limited table
privileges in the `indexing` schema. The indexer reads source projections through
an authenticated internal HTTP API using a dedicated service credential; it has
no permission to read source commerce tables. Qdrant has a separate API key.
Credentials remain outside Git.

Vector candidates are rechecked against current source existence, version and
permissions before being returned. Customer events do not produce customer
embeddings; product and order projections exclude direct customer PII. A lagging
index can omit a result, while current source checks prevent returning deleted,
obsolete or unauthorized candidates. The frozen outbox and Kafka earliest replay
provide initial indexing; full reconciliation and collection rebuild are phase 4.

| Command | Scope |
|---|---|
| `make test` | Source Java suite with real PostgreSQL and branch coverage gate |
| `make test-cdc` | CDC integration suite with PostgreSQL, Kafka and Connect |
| `make test-search` | Search/index integration suite with real dependencies and controlled embeddings |
| `python3 scripts/test-model-init.py` | Reject changed manifests, wrong dimensions and failed downloads |
| `make test-real-model` | Explicit local BGE-M3 search, tenant isolation, current-version and deletion checks |
| `make format` | Source Java formatter |

Run `make local-up` and `make seed` before the real-model check. It creates and
cleans up synthetic products and records successful results in
`.local/phase3-evidence/real-model-search.json`. Its small query sample and observed
freshness are integration evidence, not the sustained-load, recall or recovery
acceptance measurements planned for phase 8. Routine CI uses controlled embeddings;
the separate **Real embedding verification** workflow explicitly downloads and
runs the actual model when manually dispatched.

## Dependency and model pins

The standalone [search Maven build](services/search/pom.xml) pins Spring Boot
4.1.3 and Spring AI 2.0.3 on Java 21. Use the
[Spring AI 2.0.3 source and release](https://github.com/spring-projects/spring-ai/releases/tag/v2.0.3)
when checking its API; newer documentation can describe incompatible APIs.

[Search Compose](compose.search.yaml) pins official Qdrant `v1.20.0` and Ollama
`0.32.6` images by immutable registry digest. The pins were resolved from their
respective official repositories with `docker buildx imagetools inspect`.
Upstream sources: [Qdrant installation](https://qdrant.tech/documentation/installation/)
and [Ollama Docker instructions](https://docs.ollama.com/docker).

The embedding model is [`bge-m3:567m`](https://ollama.com/library/bge-m3:567m),
1024 dimensions, with cosine distance in Qdrant. Its reviewed registry manifest
SHA-256 is:

```text
7907646426070047a77226ac3e684fbbe8410524f7b4a74d02837e43f2146bab
```

The manifest was retrieved from the
[official Ollama registry](https://registry.ollama.ai/v2/library/bge-m3/manifests/567m).
The [initializer](docker/models/initialize.py) uses the official
[pull](https://docs.ollama.com/api/pull), [tags](https://docs.ollama.com/api/tags)
and [embedding](https://docs.ollama.com/api/embed) APIs. A changed tag is rejected;
upgrading the model requires an explicit pin review and compatible collection
strategy. Generation models are not part of phase 3.

## Internal support tickets

`POST /internal/v1/support-tickets` lets a separate service, such as the a2a-mesh
ops agent, open a tenant's support ticket after a human approval. It requires the
dedicated `SUPPORT_TICKETS_SERVICE_TOKEN` (generated by `make bootstrap`) and an
`Idempotency-Key`; a repeated `external_ref` returns the original ticket. See the
[domain contract](docs/domain.md#internal-support-tickets) and
[ADR 0004](docs/adr/0004-internal-support-tickets.md).

## Production status

Production configuration is groundwork, not a deployed service. Planned destination:
Hetzner plus Cloudflare at `legacy-ai.jasato.com`. Remote access and deployment
credentials have not been supplied. No infrastructure has been purchased.


### Durable reconciliation (phase 4, first feature)

Run `make bootstrap` to add the separate maintenance credential to an existing local installation; existing secret values are preserved. Rebuild with `make local-up`, then run `make reconcile`. To inspect/resume a known run: `bash scripts/local.sh run --rm --no-deps maintenance --run-id UUID --wait-seconds 600`. The CLI reports metadata and exits nonzero on timeout, expiry, or capacity failure; durable work continues independently of the CLI. The maintenance service is an explicit one-off profile and is not started by ordinary local startup.

Source inventory is immutable metadata (including soft-deleted products/customers), bounded to 100,000 aggregates, with ordinal pages and 24-hour expiry. Each page's admitted repair work and cursor commit together. Customers remain non-PII no-index entries. Normal indexing and repair lock the same aggregate state; exact physical point cleanup also fences other writers. Expected points are checked physically, including content hash/template/model metadata. Source 404 alone means absence; malformed/empty successes and dependency errors preserve pending work.

`complete` means the admitted inventory and physical scan were processed, not a global source/Kafka consistency watermark. A moving physical scan can miss a late remote write; repeat reconciliation after writes settle. Future-version points are preserved and counted as `future_preserved`. Dimension and metadata checks do not prove semantic vector integrity: finite, same-dimensional vector corruption with unchanged metadata requires re-embedding through force backfill. Alias switching remains pending; controlled backfill and quarantine replay are described below.

Storage is explicitly bounded: 16 active source snapshots, 10,000 retained source run IDs; 10,000 index runs, 200,000 repair jobs per run and 1,000,000 total jobs. Capacity failures are explicit, never successful empty scans. Expired source rows are cleared on a later snapshot creation while expired IDs remain to prevent accidental resnapshot/cursor reuse. Operators must preserve/export metadata audit evidence, then use the migration/owner credential during a stopped-search maintenance window to archive old terminal index runs and their completed repair jobs (retain at least 30 days). Runtime roles cannot delete index audit/history. Do not purge source run IDs: the 10,000-ID limit deliberately requires an explicit retention/epoch design before further operation. No automatic evidence loss is hidden behind capacity cleanup.

A narrow warm-model smoke is `python3 scripts/test-real-repair.py`: it creates its own synthetic product, verifies authorized search, removes only that product's exact physical point, runs the maintenance CLI and proves the current authorized hit returns, then deletes its own product. This is functional evidence, not a freshness SLA.


### Explicit source backfill and quarantine recovery

`make backfill` submits a durable full source inventory run with `force_embeddings=true`. Unlike reconciliation, it re-embeds every live source projection even when existing metadata matches, repairing an intact-metadata wrong vector. It uses the authenticated source API independently of retained Kafka history and keeps live Kafka consumption running. Existing state/version/tombstone history is preserved; customers and deleted projections never embed. It uses the same pinned BGE model/template and physical collection; this is not a generation/alias rebuild or arbitrary model migration.

The maintenance CLI prints its request UUID **before** admission so ambiguous responses can be retried safely. Reuse the same UUID and identical arguments; changed targets return 409. Examples:

```sh
bash scripts/local.sh run --rm --no-deps --entrypoint python maintenance /recover.py backfill --request-id UUID
bash scripts/local.sh run --rm --no-deps --entrypoint python maintenance /recover.py projection --tenant TENANT_UUID --type product --aggregate PRODUCT_UUID
bash scripts/local.sh run --rm --no-deps --entrypoint python maintenance /recover.py notification --receipt QUARANTINED_RECEIPT_UUID
bash scripts/local.sh run --rm --no-deps --entrypoint python maintenance /recover.py status --request-id UUID
```

Projection retry resets only the selected durable aggregate state for the normal worker to refetch current source. `admitted` is not completion: the request subsequently reports source application or quarantine again. Notification replay reads the existing quarantined receipt's exact topic/partition/offset with a separate manually assigned consumer; it never resets or commits the live consumer group's offsets. Retained bytes must match the stored hash and pass today's unchanged strict contract. Invalid bytes remain `still_invalid`; no payload is reconstructed from a hash. `expired`, `offset_unavailable`, `hash_mismatch` and `event_id_collision` are explicit failures. For an expired offset, submit a new source backfill request to reconstruct current state; historical event loss is not magically restored.

Original quarantine receipts remain intact. A canonical event-ID/hash registry arbitrates concurrent normal receipt and replay admission, independently of the inbox's unique transport offset. The registry, monotonic desired-state update and replay progress commit atomically. No arbitrary event payload is persisted. Registry entries are immutable to the runtime and must remain for the deduplication horizon; do not purge them independently of inbox/tombstone retention. Recovery requests are bounded to 10,000 records; retain/export audit evidence and archive old terminal requests with an owner credential during maintenance before exhausting that bound. No automatic pending-work deletion occurs.

`python3 scripts/test-real-backfill.py` corrupts only its own synthetic product's vector while keeping its metadata intact, executes the full force-backfill CLI and verifies the original BGE vector/current authorized hit return, then deletes its product. This is functional evidence rather than a load/freshness claim.

Versioned BGE template rebuild, activation, retained rollback and explicit abort/prune: see [the generation runbook](docs/phase4-generations-handoff.md). `make reindex` builds a candidate; `make generation-status` shows durable lifecycle and admitted work. Activation remains an explicit admin operation.

## Analytics

`make local-up` includes the analytical services. To add them to an already
running source/search stack, use `make analytics-up`. `make analytics-query`
reads actual Iceberg metadata/files through DuckDB. `make analytics-reconcile`
creates an immutable source baseline, waits for its publication and compares
exact grouped counts/amounts, retaining its UUID and evidence under `.local`.
Repeat with `BASELINE_ID=<uuid>` after an uncertain response; do not invent a new
baseline just to hide a failed comparison.

`make test-analytics` runs the isolated PostgreSQL/Kafka Go suite with race
detection. `make test-lake` creates its own credentials, Docker project and volumes,
checks uncertain commits and independent reads, then verifies Dagster publication
and persistence across a full analytical-service restart. It only removes its own
test resources. Neither command accesses a host `.aws` directory. The runtime
uses explicit service credentials; catalog, S3, Dagster and database ports are not
published to the host.

See [phase 5 architecture and recovery](docs/phase5-analytics.md). A single broker,
PostgreSQL instance and S3 backend are not high availability. Historical v1 events
have no reconstructed facts. Physical erasure of old snapshots, remote deployment,
backup/restore and sustained freshness/load targets remain separate work.

## License

[MIT](LICENSE).

# Legacy to AI

Private portfolio project: a Spring commerce monolith with transactional outbox,
CDC-driven incremental semantic search and planned analytical projections.

Phases 0–2 provide the commerce source, permissions, outbox, Kafka and Debezium.
Phase 3 adds a separate Spring AI search/index service, Qdrant and local BGE-M3
embeddings. Its integration and release evidence is tracked in the
[phase 3 handoff](docs/phase3-handoff.md); the presence of these components does
not establish the phase 8 acceptance targets. Reconciliation, analytics,
the assistant and remote deployment remain subsequent phases. See the
[approved plan](docs/plan.md), [domain/API contract](docs/domain.md) and
[CDC operations](docs/cdc.md).

## Native Docker

Requires Docker Engine and Compose on Linux or WSL2. Application builds and Java
tests run in containers; host Java and Maven are unnecessary. The explicit
real-model check additionally uses Python 3 from the host standard library.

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
3.5.16 and Spring AI 1.1.8 on Java 21. Use the
[Spring AI 1.1.8 source and release](https://github.com/spring-projects/spring-ai/releases/tag/v1.1.8)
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

## Production status

Production configuration is groundwork, not a deployed service. Planned destination:
Hetzner plus Cloudflare at `legacy-ai.jasato.com`. Remote access and deployment
credentials have not been supplied. No infrastructure has been purchased.

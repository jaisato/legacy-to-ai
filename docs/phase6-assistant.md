# Phase 6 — authorized AI experience

## Read-only tools

`POST /api/v1/mcp` implements stateless MCP Streamable HTTP with JSON responses,
protocol `2025-06-18`. The native transport is Bearer authenticated on every
request, using the same expiring/revocable opaque tokens as REST. No cookie or
administrator service token is accepted. This is a manually configured private
MCP endpoint, not an OAuth discovery/authorization server.

Send `Content-Type: application/json`, `Accept: application/json, text/event-stream`
and `MCP-Protocol-Version: 2025-06-18`. Initialize first using `initialize`, then
`notifications/initialized`. Discover via `tools/list`, invoke via `tools/call`.
Requests are bounded to 16 KiB. Tool admission allows 120 calls per identity
per minute per process, with at most 1,024 active identity windows. GET/SSE and DELETE sessions return 405; no sessions,
server notifications, batching, resources or mutation capabilities are advertised.
Browser Origin requests are rejected; connect using a native MCP client.

Tools: `search_products(query)`, `get_product(id)`, `get_order(id)`,
`list_my_orders()`. UUID detail requests use source authorization; search uses the
existing verified-source search service and removes order hits. My orders requires
a customer identity and returns at most the first 20, ordered by ID. It does not
claim to return all orders. Tenant/customer/role cannot be supplied as arguments.
An inactive identity fails closed. Tool execution failures disclose no object data;
invalid arguments and unknown tools return JSON-RPC errors. Output includes source
versions and has `Cache-Control: no-store`.

Protocol reference: https://modelcontextprotocol.io/specification/2025-06-18/basic/transports
Tool reference: https://modelcontextprotocol.io/specification/2025-06-18/server/tools

The assistant and native UI are described below; features are published in separate PRs.

Feature 1 review: checked the capability allowlist, shared authorization, revocation,
current-source hydration, JSON-RPC error handling, Origin rejection and input bounds.
Local full verification passed with the existing 85% branch coverage gate; CDC
integration also passed before the transport-bound refinements. CI repeats CDC on
the final commit. No unresolved feature-1 review findings.

## Grounded assistant API

`POST /api/v1/assistant` accepts `{"question":"Mis pedidos"}` (1–1,000
characters) with the caller's Bearer token. Responses contain `status`, `message`,
`tool` and `evidence`; each evidence item includes entity type, ID, version,
a REST reference and current facts. There is no conversation memory or semantic
cache. `answered` and `abstained` return 200; model/search outage or admission
exhaustion returns 503. Authentication failures remain 401. Responses are no-store.

Spring AI 1.1.8 calls an OpenAI-compatible chat endpoint configured with
`ASSISTANT_MODEL_BASE_URL` (origin, without `/v1`), `ASSISTANT_MODEL` and
`ASSISTANT_MODEL_API_KEY`. No configuration means explicit unavailability, not
fabricated answers. Production may configure InferaGate; no production provider
has been exercised by this feature. The provider sees only the policy and the
user's question. Neither source evidence nor credentials/identity are sent as
messages. A question can itself contain personal information; remote-provider
selection therefore remains an operator choice.

The model selects one read tool in strict JSON. It has no registered callbacks,
no recursive agent loop, no administrator token and no mutation capability. IDs
must appear in the question; search terms must be exact substrings. The shared
read-tools service rechecks the active identity after the model wait. Source text
never enters the model context. Display messages are deterministic Spanish text;
all transactional facts and references come from the authorized source result.
This deliberately provides cited factual responses rather than unrestricted
free-form model prose. Missing evidence, invalid plans and denied objects abstain.

Model calls have a 3-second connect timeout, 60-second socket read timeout, no
retries, a 256-token generation limit and a 64-KiB response bound. Two concurrent
calls are admitted per application instance; per-identity minute quotas also
apply. The read timeout is an inactivity timeout, not a total wall-clock deadline.
Sustained-load limits and distributed quotas remain phases 7/8 work.

Feature 2 review checked prompt-injection boundaries, invented IDs, ownership,
revocation during inference, source changes between requests, concurrency release,
model failure and oversized responses. Local clean verify: 67 tests, zero failures,
one opt-in CDC skip; the unchanged 85% branch coverage gate passed. Deterministic
HTTP tests exercise Spring AI against the same chat-completions wire shape. Native model and browser verification are recorded in feature 3 below.

## Native UI and generation

`make local-up` now includes the `assistant` profile. `make assistant-up` adds
just local generation and rebuilds the app on an already-running core stack.
The model validation runs once after Ollama is ready so Compose waits only for
long-running services in the assistant profile. The one-shot task has an explicit
exit-code check through `docker compose wait`.
The Spanish browser entry is `/shop/assistant`; normal login and CSRF protection
apply. References open `/shop/evidence/{type}/{id}` with fresh source permissions,
readable facts and per-entity index metadata. Search results also link there.
`GET /api/v1/synchronization/{type}/{id}` exposes the same metadata to Bearer
clients, with no-store caching. Internal metadata requires the search service token
and uses the active generation under its existing read fence. Error details and
other entities' metadata are not exposed. Applied state describes worker records,
not an independent physical Qdrant probe.

Local generation uses a separate Ollama 0.32.6 container and model volume, no
published port, no source credentials, UID 10001, 8 GiB limit, six CPUs, one loaded
model, one parallel inference and a queue of two. BGE-M3 retains its own container
and volume. Qwen2.5 7B Q4_K_M is pinned to manifest
`845dbda0ea48ed749caafd9e6037047aa19acfcfd82e704d7ca97d631a0b697e`;
its approximately 4.7 GB download is persistent. Bootstrap checks the manifest
and performs real JSON generation. The application trusts this operator-controlled
local model server after bootstrap; it is not continuous cryptographic attestation.
The 4,096-token context and 256-token generation cap suit single-question routing.
The selected 7B model uses Apache 2.0, unlike Qwen2.5 3B's research license.
References: https://ollama.com/library/qwen2.5:7b and
https://docs.ollama.com/api/openai-compatibility.

Run `make renew-demo assistant-demo-order test-real-assistant` for native functional checks.
The optional `assistant-demo-order` fixture creates and immediately cancels one
order for the original synthetic customer when they have no orders, restoring
stock. It uses the demo administrator only to locate that synthetic customer and
the operator to cancel; neither credential enters the assistant or model. The
cancelled order and its outbox events are retained. Subsequent fixture runs write
nothing when a customer order already exists. This reads
the synthetic demo catalog and orders without commerce mutations and preserves
separate timestamped reports, including failures, under `.local/phase6-evidence`.
Optional browser verification uses `scripts/test-assistant-browser.cjs` with an
installed Playwright supplied through `PLAYWRIGHT_MODULE`; no browser or evaluation
dependency enters the execution image. The customer fixture must have an order.
The scripts cover the real model and MCP alongside fresh source references, tenant
isolation, unsupported questions, mutation abstention and synchronization. These
checks do not substitute for the frozen multilingual corpus or sustained load in
phase 8.

## Feature 3 verification and review

Local source verification passed 69 tests (one opt-in CDC skip), with 93.13%
branch coverage against the unchanged 85% gate. The first full search run passed
84 of 85 tests; the new visibility fixture alone failed because it lacked the
active Qdrant alias. After creating that alias in the fixture, its real
PostgreSQL/Qdrant test passed. The failed log and reports are retained; CI runs
the full 85-test search suite on the publication commit.

Native report `native-20261115T134426Z.json` passed eight real-model questions:
product price/stock, cross-tenant product denial, own orders, own order status,
cross-tenant order denial, unrelated knowledge abstention, mutation abstention
and semantic product discovery. Every returned ID/version and transactional fact
was compared with its authorized REST source. MCP initialization, discovery,
read invocation, cross-tenant denial and unknown mutation rejection also passed.
Observed question durations were 1.68–8.61 seconds in this functional run; these
are not a load test or an accepted latency SLA. Earlier passing product-only
runs (including longer durations) remain in the evidence directory.

The first browser attempt reached the assistant but stopped because the demo
customer had no orders. A synthetic order was then created and cancelled, with
stock restored, and the browser run passed login, assistant submission, cited
order navigation, synchronization and mutation abstention without page errors.
The initial missing-fixture log is preserved. Browser screenshots and reports
are private local evaluation artifacts, not execution-image dependencies.

Review covered source authorization before/after metadata reads, active-generation
fencing, absence of global/error metadata disclosure, escaping untrusted source
text, session/CSRF boundaries, read-only tool capabilities, model isolation and
explicit unavailable states. No unresolved phase-6 functional review findings.
Phase-8 multilingual corpus, quality scores, sustained load and the previously
recorded embedding latency issue remain outside this functional acceptance.

Publication review found a pre-existing inventory-test assumption in CI run
`43720790575`: the test searched only the first 200 rows of a new snapshot. Added
fixtures made that assertion depend on random tenant IDs/test ordering. A local
regression with 201 customers in the target tenant reproduced the failure; the
assertion now reads every cursor page. The failure log is preserved. CI cleanup
also skips Compose when setup failed before `.env.local` existed, avoiding a
secondary cleanup error. No production inventory behavior was changed.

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

The assistant, UI and native generation feature PRs are pending.

Feature 1 review: checked the capability allowlist, shared authorization, revocation,
current-source hydration, JSON-RPC error handling, Origin rejection and input bounds.
Local full verification passed with the existing 85% branch coverage gate; CDC
integration also passed before the transport-bound refinements. CI repeats CDC on
the final commit. No unresolved feature-1 review findings.

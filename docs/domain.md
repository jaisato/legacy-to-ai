# Commerce monolith

The source database owns customers, products and orders. All money is EUR and uses
PostgreSQL numeric / Java BigDecimal. Order lines preserve the product name and
unit price at purchase. Product edits never rewrite historical orders.

## Identity and permissions

Browser requests use BCrypt passwords, server sessions and CSRF-protected forms.
API requests require an opaque Bearer token; browser cookies and HTTP Basic do not
authenticate `/api/**`. Tokens are random 256-bit values stored only as SHA-256
hashes in PostgreSQL, with explicit expiry and revocation. Every request reloads
active identity and role state, including browser sessions.

Identities belong to one tenant. ADMIN and OPERATOR manage that tenant's catalogue,
customers and orders. CUSTOMER can read the tenant's products, their own customer
record and their own orders, and create orders for themselves. Cross-tenant IDs
return 404; forbidden operations return 403. The demonstration has no public
registration or external identity provider.

`make seed` creates two synthetic tenants with admin, operator and customer users.
It writes random passwords and one-hour API tokens to `.local/credentials/demo.json`
(mode 0600); it does not print credentials. Existing identities and files are
preserved. `make renew-demo` renews tokens for the same users without changing
passwords or memberships. `make local-check` renews demo tokens before its HTTP
checks. Never commit or publish that file. Normal application requests cannot
invoke these administrative CLI profiles.

## REST contract

All routes begin with `/api/v1`. GET collections accept `limit` (1–200, default 50)
and `offset` (0–1,000,000). Mutations require `Idempotency-Key` (1–128 characters,
letters, digits, period, underscore, colon or hyphen). Responses are JSON; mutation
success returns 200. The replay of a successful mutation returns its saved result.
Reusing a key with different parameters returns 409. The key is scoped by tenant,
principal and operation/route. Failed transactions do not leave completed records.

| Resource | Routes | Mutable fields |
|---|---|---|
| Customer | GET/POST `/customers`; GET/PUT/DELETE `/customers/{id}` | name, email |
| Product | GET/POST `/products`; GET/PUT/DELETE `/products/{id}` | sku, name, description, price, stock |
| Order | GET/POST `/orders`; GET `/orders/{id}`; PUT `/orders/{id}/status` | customerId and lines on create; status thereafter |

PUT requests include `version`; DELETE uses `?version=N`. Stale versions return
409. Order creation accepts `lines: [{productId, quantity}]`; quantities are
positive and duplicate product lines are rejected. Rows are locked in product-ID
order. Stock cannot become negative under concurrent orders.

Transitions: CREATED → CONFIRMED → SHIPPED → DELIVERED. Cancellation is allowed
only from CREATED or CONFIRMED, restoring stock exactly once. Products deleted
while referenced by old orders remain tombstones; cancellation never republishes
them as active products. Customer deletion removes the current name/email and
disables linked identities. This is not a claim of physical erasure from historical
backups or idempotency records.

## Internal support tickets

`POST /internal/v1/support-tickets`, `GET /internal/v1/support-tickets/{id}` and
`GET /internal/v1/support-tickets?tenant_id=…&external_ref=…` serve
service-to-service callers such as the a2a-mesh ops agent. They require
`Authorization: Bearer` with `SUPPORT_TICKETS_SERVICE_TOKEN`, a dedicated
credential of at least 32 characters compared in constant time. Missing or wrong
credentials, including the index service credential and user API tokens, return
401; an unset or shorter token rejects every request. `make bootstrap` generates
it in `.env.local` and Compose passes it only to the source application.

A ticket belongs to one tenant. The caller sends `tenant_id`, `external_ref` (64
lowercase hex, unique per tenant), `category` (infrastructure, rolling_stock,
weather, third_party, staff, other), `priority` (P1–P4), `title` (1–120 code
points, not blank), `description` (1–2000), `affected_lines` (1–20 unique IDs
matching `[A-Za-z0-9_-]{1,16}`), `approved_by` (human subject, 1–200) and
`approval_ref` (SHA-256 hex of the approval token, never the token). The source
sets `status`, `opened_by` (the service principal), `created_at`, `updated_at`
and `version` (1 on creation). Statuses are returned in uppercase (OPEN,
ACKNOWLEDGED, CLOSED; new tickets are OPEN); the mesh adapter maps them to the
lowercase `ticket-ref.v1` values with `port: "legacy-to-ai"`.

The content of a ticket is everything the caller sends except `approved_by` and
`approval_ref`. POST requires `Idempotency-Key` as above, scoped to tenant,
service principal and route and compared on content. A new `external_ref`
returns 201 with `{ticket_id, external_ref, status, opened_at}`. The same
`external_ref` with the same content returns 200 and the same ticket under any
key, which covers crash re-delivery and re-approval; the first approval stays
stored. Different content for that `external_ref`, or a reused key with
different content, returns 409. Invalid input returns 400
`{"error":"Invalid request"}` without echoing values; an unknown tenant returns
404. Both GET routes return every stored field, with `opened_at` for
`created_at`, or 404. Status transitions and listing are not implemented; a
transition must compare `version`.

The ticket and its `support_ticket.opened` event commit in one transaction. The
event facts hold `external_ref`, category, priority, status and line IDs; title,
description and approval fields stay in the source. See
[ADR 0004](adr/0004-internal-support-tickets.md).

## Outbox and database privileges

Each successful business mutation and its notification event commit in one
transaction. Stock changes also increment the product version and emit an event.
The envelope in `contracts/event-v1.schema.json` contains IDs, type, version and
timestamps, not customer names, emails, addresses or generated text. The aggregate
key is `tenant:type:id`; a unique index prevents multiple events for one aggregate
version. CDC delivery is implemented in the following phase.

A provisioning service creates separate PostgreSQL roles. The migration process
owns the schema and executes Flyway, then exits. The web process receives only the
runtime secret, with table permissions but no schema creation or ownership.
The runtime can insert/read outbox rows, not update/delete them. Provisioning can
upgrade the existing foundation volume without deleting it.

## Verification

`make test` runs formatter checks, real PostgreSQL Testcontainers tests, and an
85% branch-coverage gate. Tests cover permission isolation, token lifecycle,
CSRF, request replay/conflict, optimistic versions, immutable order-line prices,
stock races, cancellation, notification shape and rollback. `make local-check`
exercises HTTP against the running stack using dedicated synthetic records and
soft-deletes its temporary customers/products afterward; cancelled orders and
outbox history remain as audit evidence.

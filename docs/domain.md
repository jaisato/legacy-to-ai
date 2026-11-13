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

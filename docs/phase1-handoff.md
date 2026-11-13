# Phase 1 review and publication handoff

The implementation was reviewed on `feat/domain`, based on merged foundation
PR #1, then published as three independently verified feature increments:
identity (`feat/identity`, PR #2), catalogue (`feat/catalog-outbox`, PR #3),
and orders (`feat/orders-demo`). The feature branches are stacked; merge them
in that order and retarget each dependent PR to `main`. Combined verification
does not substitute for staged verification.

## Identity and database isolation

Include POM quality/security dependencies, formatter changes to existing Java,
`security/**`, `bootstrap/MigrationApplicationRunner`, V2 identity migration,
application/migrate configuration, provisioning script, Compose role changes,
bootstrap/local/test scripts, and tests `DatabaseTestSupport`, `FoundationTest`,
`IdentitySecurityTest`. Preserve the foundation local-check and Makefile until
seed/domain functionality is included. The API filter is deliberately stateless
and rejects browser-session authentication.

## Catalogue and transactional notifications

Add `CatalogService`, `DomainException`, `EventWriter`, `Idempotency`, `Requests`,
`CatalogController`, `ApiErrors`, V3 catalogue migration, `CommerceTestSupport`
and `CatalogTest`. Requests includes passive order record types for the following
feature; no order endpoint is exposed yet. Do not include demo seeding before its
own verification is available. The migration and provisioning both protect
outbox against runtime UPDATE/DELETE.

## Orders and usable demonstration

Add `OrderService`, `OrderController`, `ShopController`, V4 order migration,
`DemoSeeder`, `Transactions`, seed profile and scripts, shop/landing templates,
final Makefile and live HTTP smoke, `OrderTest`, `SeedAndShopTest`, and completed
README/domain documentation. The seed command issues private credentials; the
renewal option changes only API tokens. The smoke creates its own records and
retains cancelled order/event history while soft-deleting its customer/product.

## Evidence and boundaries

The combined real-PostgreSQL suite, coverage and live HTTP smoke are reported to
the coordinator with exact log paths. Independent review identified a UUID-order
mismatch between Java and PostgreSQL and null order-line validation; both were
corrected with regression tests before final publication.

No CDC, model inference, analytical sink, production deployment or complete
physical data-erasure claim belongs to this phase. No external infrastructure or
other local project was changed. Future phases must keep the source API as the
permission and current-version authority.

Latest combined verification: 35 tests passed, zero failures/errors, 94.64%
branch coverage (106/112); formatter and diff checks passed.
Log: `/tmp/legacy-domain-test-reviewed.log`. The live Docker upgrade and HTTP
smoke use `/tmp/legacy-domain-up-reviewed.log` and
`/tmp/legacy-domain-smoke-reviewed.log`. These are local execution evidence,
not GitHub CI results. Each PR must also pass CI on its exact head before merging.

Staged publication checks also passed independently: identity 8 tests and
24/26 covered branches (92.30%); catalogue 18 tests and 48/56 (85.71%);
orders 35 tests and 106/112 (94.64%). Each stage retained the 85% gate and
used an isolated Docker startup check without downgrading the live user stack.
Orders additionally runs private demo seeding and the real HTTP domain smoke.

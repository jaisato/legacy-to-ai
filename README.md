# Legacy to AI

Private portfolio project: a Spring commerce monolith with transactional outbox,
followed by CDC-driven incremental AI and analytical projections.

The foundation and phase 1 identity, catalogue, customers, orders and transactional
outbox are merged and verified. Phase 2 adds Kafka and Debezium CDC; local
recovery validation and independent review passed before publication. Vectors, analytics and the assistant
remain later phases. See the [approved plan](docs/plan.md),
[domain/API contract](docs/domain.md) and [CDC operations](docs/cdc.md).

## Native Docker

Requires Docker Engine and Compose on Linux or WSL2. No host Maven, Java, Go or
Python installation is required.

```sh
make local-up
make seed
make local-check
```

Open http://localhost:18081/shop and use a generated demo account from the private
`.local/credentials/demo.json` file. Browser login uses its username/password; API
calls use its token. `make renew-demo` refreshes the one-hour tokens without
changing users. Do not publish the credential file.

`make test` runs the Java suite with real PostgreSQL in disposable containers and
checks branch coverage. `make format` applies the Java formatter. `make local-down`
stops only this stack and preserves its data volumes. The local wrapper isolates
its configuration from inherited shell secrets and project names.

Production configuration is groundwork, not a deployed service. Planned destination:
Hetzner plus Cloudflare at `legacy-ai.jasato.com`. Remote access and deployment
credentials have not been supplied. No infrastructure has been purchased.

# Legacy to AI

Private portfolio project: incremental AI over a Spring commerce monolith using transactional outbox and CDC.

**Current implementation: phase 0 foundation only.** Domain operations, CDC, AI, analytics and remote deployment are not implemented yet. See [approved plan](docs/plan.md).

Requires native Docker Engine + Compose, Bash and Make. Java/Maven/Go are not required on the host.

```sh
make local-up
make local-check
make test
```

UI: http://localhost:18081/. The local database is isolated and has no host port. `make local-down` preserves volumes. Credentials are generated into ignored `.env.local` with mode 0600.

Tests use Docker-backed PostgreSQL through Testcontainers and need access to the Docker socket. Do not run untrusted code with that access. Production override is only groundwork; no remote deployment exists.

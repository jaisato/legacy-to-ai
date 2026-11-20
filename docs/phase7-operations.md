# Operations and telemetry

Run `make local-up`, then `make ops-up`. Grafana listens on
[localhost:18300](http://localhost:18300/d/legacy-operations). The account is
`admin` with the password in `.local/observability/grafana-password`.
Prometheus and Tempo remain on the Compose network. The source metrics route
requires a separate scrape token. Operational services persist data in named
volumes, with Prometheus limited to seven days or 1 GB of retained blocks and
Tempo configured for 72 hours of trace retention.

Use `make renew-demo ops-check` to create a synthetic product and follow its
trace from HTTP through the outbox and index receipt to application and
embedding. The command removes the product from the live catalog on exit.
Temporarily unavailable Tempo or Prometheus does not interrupt business writes.
The local profile samples every request while running. Use
`make local-up` to restore default app and search settings.

The dashboard shows query and document embedding latency, search/assistant
latency, HTTP errors, heap and process CPU, model tokens, backlog and
quarantine counts, and five-minute p95 database-derived freshness. Index
freshness uses completed product/order receipts. Several versions of an
entity can be satisfied when its newest projection is applied. Analytics
freshness uses the persisted Iceberg publication acknowledgement and excludes
baseline snapshots. A window without recent completions has no percentile.
Token counters report provider usage. They can support cost estimates once
production prices are known.

Only route templates and bounded technical labels belong in the telemetry.
W3C traceparent carries random trace and span IDs, and may be absent on older
records or untraced writes. The indexer picks the newest eligible pending
trace for a coalesced application. The read-only analytics exporter returns
aggregates and uses the existing analytics reader role.

## When an alert fires

- **Telemetry target down.** Check `bash scripts/local.sh ps` and readiness for
  the affected service. Review dependency logs and disk space. Restart stopped
  services with `make local-up ops-up`. Preserve volumes and credentials.
- **Oldest index receipt above 60 seconds.** Compare embedding latency, search
  errors and pending receipts. Verify Ollama readiness, the active alias and
  Connect with `make cdc-check`. Use `make generation-status` for the current
  generation and follow the index repair runbooks for a confirmed divergence.
- **Quarantine.** Diagnose the contract or unavailable dependency before using
  the authenticated replay procedures. Retain the original failure evidence.
- **Analytics publication delayed.** Check analytics ingest, Dagster, Polaris
  and S3 readiness. Inspect the unresolved batch and resume it using the
  procedure in [phase 5](phase5-analytics.md).
- **Search errors.** Compare p95 embedding time with the source's five-second
  timeout. Check whether queueing and worker traffic coincide with slow
  queries. Timeouts alone do not establish vector corruption.

Prometheus evaluates the included rules. Grafana can query `ALERTS`. The
provider does not route alerts to an external recipient.

Configuration references are [Spring Boot 3.5 tracing](https://docs.spring.io/spring-boot/3.5/reference/actuator/tracing.html)
and [Tempo configuration](https://grafana.com/docs/tempo/latest/configuration/).

Native verification on 2026-11-20 took a synthetic product from an HTTP
write through Kafka, inbox receipt, generation application and BGE
embedding under a single trace. All four Prometheus scrape targets were
healthy. Promtool verified target, backlog and quarantine alert behavior.
The earlier detached embedding-span attempt and the initial Tempo mount
failure are retained under `.local/phase7-evidence`.

A separate startup failure left PostgreSQL, Kafka, Connect and Ollama
stopped. Their runtime restart policy differed from Compose. Reapplying
Compose restored the existing data and core services. PostgreSQL now gets
up to 60 seconds to stop cleanly. The host-level reason for the earlier
policy drift remains unverified.

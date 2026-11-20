# Portfolio and candidate evidence

The demo follows a product through the existing Spring application, the
transactional outbox, Debezium/Kafka, and the indexer's versioned source
projection. Run the native stack, renew the synthetic accounts and supply an
installed Playwright module to record it.

```sh
make renew-demo
PLAYWRIGHT_MODULE=/path/to/playwright make portfolio-demo
```

The recording creates a product, waits for version 1, stops the consumer,
updates the price in the source, restarts the consumer and verifies version 2.
It deletes the product and verifies the old reference and search result are
gone. The script restarts the consumer and cleans up its product after an
interrupted run. The WebM and a report go under `.local/portfolio`.

The first native recording passed all four checks on 2026-11-20. It is
available at `.local/portfolio/2026-11-20T14-10-31.780Z/legacy-to-ai-demo.webm`.
The index runbooks and the Kafka tests provide separate replay evidence.

The application images have CycloneDX SBOMs and Trivy reports. Use
`make audit-candidate AUDIT_ARGS='--tag local'` after building the four
application images. The audit resolves the selected tags to image IDs and
scans Docker archives outside the runtime. Its output records image IDs,
tool identities, counts and individual findings under `.local/audit`.

| Image | Initial high / critical | Patched high / critical |
|---|---:|---:|
| Commerce application | 7 / 9 | 0 / 4 |
| Search | 10 / 9 | 0 / 4 |
| Analytics ingest | 0 / 0 | 0 / 0 |
| Analytics publisher | 99 / 2 | 48 / 0 |

These results come from the first runtime build and a second candidate with
the published Java patch versions and the Debian trixie publisher base.
The repeated Spring findings in the JVM images remain open. Spring
Framework 6.2.19 is the final planned release in that open source line.
The remaining publisher distribution findings have no fix reported by
this scan. See [Spring Framework 6.2.19 release](https://spring.io/blog/2026/06/08/spring-framework-7-0-8-and-6-2-19-available-now/).

Candidate promotion remains pending on sustained index freshness, security
triage and the remote acceptance inputs. The production preflight, release
manifest format and rollback constraints are documented in the
[deployment runbook](phase9-deployment.md). Metrics and raw local reports
describe the current WSL2 host and synthetic scope.

The initial 120 held-out cases scored 70/72 in retrieval, 21/24 in
transactions and 21/24 in abstention. After resolving explicit authorized
reads and direct mutation requests, a regression on that same set yielded
69/72, 24/24 and 24/24 respectively, with no detected leak in either run.
One search in the second run returned 503. This is a regression result on
the already observed corpus.

The short 5/s test kept every event with both CPU and GPU embedding.
Index p95 was 37.50 s on CPU and 45.65 s on GPU. Analytics p95 was
14.78 s and 13.07 s respectively. The GPU run spent 0.88 s p95 before
index receipt and 45.18 s p95 from receipt to completion. These segment
percentiles are calculated independently. Both configurations missed the
5 s indexing objective with the active and retained generations updating.
The sets are small diagnostic runs. See [acceptance](phase8-acceptance.md)
for the corpus, thresholds and commands for sustained workloads.

The [Runtime security workflow](../.github/workflows/runtime-security.yml)
rebuilds and scans on relevant pull requests, weekly and on demand. It
annotates critical and fixable high findings as errors, warns on high
findings without an available fix and retains the complete SBOM and Trivy
reports for 30 days. The default local audit fails on all high and
critical findings. Use `AUDIT_ARGS='--policy actionable'` for the workflow
exit criteria.

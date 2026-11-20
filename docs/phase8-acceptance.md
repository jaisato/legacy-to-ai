# Acceptance evidence

`make eval-validate` checks the frozen corpus hashes and split. The catalog and
assistant fixtures provide 150 labeled queries across Spanish, Catalan and
English. Translations of each intent stay together. There are 30 development
and 120 acceptance queries. Run the evaluation against a warmed native stack.

```sh
make renew-demo assistant-demo-order
make eval EVAL_ARGS='--split development'
make eval EVAL_ARGS='--split acceptance'
```

The evaluator creates and deletes 30 synthetic products, waits for their source
versions to be applied, then checks Recall@10, exact current source fields and
authorized references. Transport failures count as failures. It uses a customer
in the second tenant to exercise negative object access. It stores each run
in `.local/evaluation`, including failures and partial runs.

`EVAL_PROJECT=legacy-to-ai-eval-fixture make eval-dataset` seeds a separate,
empty source database with a fixed set of 2 tenants, 1,000 customers, 10,000
products, 50,000 orders and 61,000 v2 outbox events. The fixture uses a single
transaction and rejects reruns against a populated source. The corpus run uses
a smaller, aligned proof catalog. The large fixture has verified source
cardinality, with its full embedding and analytical benchmark still pending.

`make eval-load` submits 5 synthetic product writes/s for 30 minutes.
`make eval-load LOAD_ARGS='--rate 20 --seconds 300'` runs the spike.
`make chaos` stops search for five minutes and keeps submitting writes.
It measures the last completion timestamp among events submitted during the
outage, relative to the restart timestamp in PostgreSQL.

Use a dedicated checkout with its own `.env.local` and unused loopback port
for an isolated test. Set `LEGACY_LOCAL_PROJECT=legacy-to-ai-eval-sustained`
for startup and seeding and pass the name and matching port to
`make eval-load LOAD_ARGS='--project legacy-to-ai-eval-sustained --port 18082'`.
The harness renews and verifies demo credentials before each run. Reports
record the running image IDs, counts, timings and HTTP failure codes. The harness
checks that the port belongs to the selected Compose project before writing,
verifies index and Iceberg acknowledgements, and soft-deletes the synthetic
products. Event and tombstone records remain.

Warm BGE-M3 before the nominal test and wait for the prior run to drain before
starting the next one. The indexer defaults to eight pollers, with one
serving the oldest eligible work across generations. Every poller acquires
the same per-entity database lock. Set `INDEX_WORKER_CONCURRENCY` in the
Compose env file if the host needs a lower limit. Ollama's independent
`OLLAMA_NUM_PARALLEL` setting defaults to four. Record whether the CPU or
GPU overlay was used with the benchmark.

On the native WSL2 host (12 CPUs visible to Docker, about 47 GiB RAM), on
2026-11-20, the first frozen evaluation had these results:

| Split | Recall@10 | Exact transactions | Negative abstentions | Detected leaks |
|---|---:|---:|---:|---:|
| Development | 18/18 | 6/6 | 6/6 | 0 |
| Acceptance | 70/72 | 21/24 | 21/24 | 0 |

The eight misses included two search misses, three false transaction
abstentions and three responses that returned an authorized order rather than
abstaining from a mutation request. The mutation capability remained absent.
The acceptance threshold requires 100% fact retrieval and 95% negative
abstention. Cases are retained in `quality-288cb1fb2af4.json`.

The short 5/s run for 12 seconds confirmed, indexed and published all 60
events. Source-to-index p95 was 37.50 s and analytics p95 was 14.78 s. That
fails the 5 s indexing target. The eight-second consumer outage at 1/s
recovered 15/15 events in 30.62 s from resumed start. Reports
`load-64229c3db086.json` and `load-cfa76e6015cd.json` record these runs and
fixture cleanup. At that revision the short load identified insufficient throughput
on this configuration without attributing the entire delay to a single
component.

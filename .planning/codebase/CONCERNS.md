---
last_mapped_commit: 12dbfd1
---

# Codebase Concerns

**Analysis Date:** 2026-12-28

Scope: the working tree under `telemetry-ingestion-pipeline/`, including uncommitted changes. Paths below are relative to that directory.

**Evidence labels:**
- **[Code]** confirmed by reading the code or config. Runtime behavior that follows from it is not reproduced.
- **[Run]** confirmed by a command run for this audit.
- **[Unverified]** inference, or depends on third-party or runtime behavior that is not checked.

**What was run:** `go vet ./...` (no findings), `go test -race -count=1 ./...` (all packages with tests pass), `go test -cover ./...`. Not run: `make integration`, Compose, kind, Helm rendering, Argo CD, Prometheus rule checks, any load test.

A search for `TODO|FIXME|HACK|XXX` (excluding `bin/`) finds nothing. The items below are not marked in the source.

## Tech Debt

**Uncommitted fixes are not what Argo CD deploys:**
- Issue: `charts/clickhouse-app/templates/migrate.yaml` (shell-free migration Job), `charts/ingester/files/alerts.yaml` and `charts/dashboards/files/pipeline-health.json` (Collector metric names) are modified but uncommitted. `origin/main` is at `12dbfd1`. [Run]
- Files: the above, `deploy/argocd/apps/*.yaml` (`targetRevision: main`)
- Impact: `make argo-up` deploys the committed versions, which use a `/bin/sh` script and `_total` metric names. Per `docs/pitfalls.md`, the Job cannot start and the alerts never fire. [Code]
- Fix approach: commit and push before using the Argo CD path.

**Schema has no migration mechanism:**
- Issue: every statement is `IF NOT EXISTS`, and the Job re-runs all files on each upgrade. There is no version table. Compose and the integration test name `0001_init.sql` explicitly. [Code]
- Files: `charts/clickhouse-app/migrations/0001_init.sql`, `deploy/compose/compose.yaml`, `internal/chwriter/chwriter_integration_test.go`
- Impact: editing an existing table definition does nothing on a live database. A new `0002_*.sql` is applied by the Helm Job but not by Compose or tests.
- Fix approach: add changes as new numbered files with idempotent `ALTER`, and make Compose and tests glob the directory.

**Fixed image tag `gbj:dev`:**
- Issue: `charts/ingester/values.yaml` and `charts/genbuild/values.yaml` use `gbj:dev` with `imagePullPolicy: IfNotPresent`. [Code]
- Impact: after `make kind-load`, `helm upgrade` leaves the pod spec unchanged, so running pods keep the old binary.
- Fix approach: tag by commit SHA, or add `kubectl rollout restart` to `kind-install`.

**Dead `fatal` channel:**
- Issue: `Consumer.fatal` is created and received from, but nothing sends on it. [Code]
- Files: `internal/consume/consumer.go`
- Impact: workers have no way to stop the process. It looks like error propagation exists when it does not.
- Fix approach: send unrecoverable worker errors on it, or delete it.

**Settings are hardcoded and duplicated:**
- Issue: `SampleRate: 20` appears in both `cmd/ingester/main.go` and `cmd/replay/main.go`. `Policy{MaxEvents: 20_000, MaxWait: 5s}` is fixed in the ingester. The Collector config exists twice. [Code]
- Files: also `charts/collector/files/config.yaml`, `deploy/compose/collector.yaml`
- Impact: changing the sample rate in one binary only makes replay select different rows from ingest. The two Collector configs already differ (health check, telemetry).
- Fix approach: move the sample rate to one shared constant or env var; keep the configs in step.

**Documentation is ahead of the code:**
- Issue: `docs/design.md` describes staged rates, fault injection, `gen_dropped_events_total`, log-normal actions per build, `internal/decode` (the package is `internal/otlp`) and per-tenant truth counts. `docs/stack.md` lists GitHub Actions and testcontainers-go, neither present, and says Kubernetes versions are not pinned although they are. [Code]
- Impact: a planner may assume these exist. `DEVELOPMENT.md` "Not built yet" is the more accurate list.
- Fix approach: mark unbuilt items in the design and stack docs.

**Generator covers a narrow slice of the contract:**
- Issue: it emits only `GetActionResult` with `hit` or `miss`, never `queue_ms`, `Execute`, `executed`, `error` or invalid events. It exposes no metrics. [Code]
- Files: `internal/gen/gen.go`, `cmd/genbuild/main.go`
- Impact: load runs do not exercise those paths.
- Fix approach: add an outcome mix and fault injection flags.

## Known Bugs

None of these is reproduced by a test unless stated.

**Counters can double when one partition retries for a long time:**
- Symptoms: `action_counters` over-counts after a partition has been retrying past the deduplication window.
- Files: `internal/flush/flusher.go` (`insert`, `FlushWithRetry`), `charts/clickhouse-app/migrations/0001_init.sql` (`non_replicated_deduplication_window = 10000`)
- Trigger: counters insert succeeds, a later step for the same batch keeps failing (the "stalls one partition" case in `runbooks/alerts.md`), and the other partitions add more than 10,000 counter inserts. The next retry re-sends counters with a token ClickHouse no longer remembers. It can recur each time the window rolls over. The same applies to a saved intent replayed after the window has passed.
- Scale: at the design's estimate of 2.4 inserts/s per table, the window is about 70 minutes. [Code; Unverified against a server]
- Workaround: fix or stop a stalled partition well inside the window.
- Fix approach: alert on the age of the oldest uncommitted batch; remember which tables succeeded within `FlushWithRetry` and skip them; persist that progress in commit metadata to cover restarts.

**One producer with scattered timestamps gets a whole batch dead-lettered:**
- Symptoms: up to about 20,000 events from many tenants go to the DLQ.
- Files: `internal/validate/validate.go` (only rejects `TS.Unix() <= 0`), `internal/chwriter/classify.go`
- Trigger: a batch whose timestamps span more daily partitions than one insert block allows. Counters are partitioned by `toDate(hour)` and inserted first. [Code; the server rejection is covered by `TestRealServerRejections`, not run here]
- Workaround: replay from the DLQ, which inserts per record.
- Fix approach: reject timestamps outside a window around arrival time as invalid events. The check must give the same answer on replay, so compare against the Kafka record timestamp, not the wall clock.

**Far-future timestamps are stored wrongly or never expire:**
- Symptoms: `hour` in counters wraps to an unrelated date for years past 2106. Future rows outlive the TTL and make the freshness panel report a negative age.
- Files: `internal/validate/validate.go`, `internal/counters/counters.go`, `charts/dashboards/files/pipeline-health.json`
- Cause: no upper bound. `ch-go` converts `DateTime` with an unchecked cast to 32 bits. [Code; Unverified on a server]
- Fix approach: same timestamp window as above.

**Replayed dead letters record the wrong offset:**
- Symptoms: `dead_letter_events.kafka_offset` holds the DLQ offset for rows written by replay, and the source offset for rows written by ingest.
- Files: `internal/replay/replay.go` (`p.Add(it.position, ...)`)
- Related: the table has no partition column, so an ingest offset is ambiguous across 12 partitions. [Code]
- Fix approach: parse the `source` header for the offset; add partition and topic columns.

**Rejected and invalid series miss their first increment:**
- Symptoms: the first rejected batch after a restart does not show in `gbj:lost_ratio:*`.
- Files: `internal/metrics/metrics.go` (only `written` is pre-initialized in `gbj_events_total`)
- Cause: `rate()` needs an earlier sample of the same series. `GbjBatchRejected` is unaffected, as it uses a plain counter. [Code]
- Fix approach: pre-initialize `{result="rejected"}` and each `invalid` reason.

**Re-running the generator with the same seed makes the tables disagree:**
- Symptoms: counters add up, while `action_requests` rows with identical keys merge away.
- Files: `cmd/genbuild/main.go` (default seed 42), `Makefile` (`bench` passes no seed), `charts/genbuild/values.yaml`
- Cause: invocation and request IDs repeat for a given seed, and the table is `ReplacingMergeTree`. Events share keys only if they also fall in the same hour. [Code]
- Also: the Job name is `genbuild-{seed}`, so changing only `rate` or `duration` fails on the immutable Job spec. [Unverified]
- Fix approach: default to a random seed and print it.

## Security Considerations

The stack is intended for local use. These matter before any shared deployment.

**Committed default passwords:**
- Risk: literal throwaway credentials for ClickHouse and Grafana are in Git, and Argo CD would apply them as they are.
- Files: `charts/clickhouse-app/values.yaml`, `charts/clickhouse-app/templates/installation.yaml`, `deploy/env/kind/values-monitoring.yaml`, `deploy/compose/compose.yaml`, `Makefile`
- Current mitigation: Compose ports bind to `127.0.0.1`; comments say local only. The ingester reads its password from a Secret. [Code]
- Recommendations: Sealed Secrets or External Secrets; no default in chart values.

**One ClickHouse user for everything:**
- Risk: ingester, replay, migration and Grafana share one user. Anyone who can run a Grafana query can write or drop tables, and read `dead_letter_events`, which `docs/design.md` says is hidden from viewers.
- Files: `deploy/env/kind/values-monitoring.yaml`, `charts/clickhouse-app/templates/installation.yaml` (network allow list is all addresses)
- Recommendations: separate writer, migrator and read-only users. [Code; effective grants Unverified]

**No transport security or authentication on the data path:**
- Risk: any pod that can reach the Collector or Kafka can inject events under any tenant, or read them.
- Files: `charts/kafka/templates/kafka.yaml` (`tls: false`), `charts/collector/files/config.yaml`, `cmd/genbuild/main.go`
- Current mitigation: cluster-internal services. A NetworkPolicy covers only `ingester` and `replay` (`charts/ingester/templates/ingester.yaml`); enforcement depends on the CNI. [Unverified]
- Recommendations: NetworkPolicies for Collector, Kafka and ClickHouse; authentication before tenants are untrusted.

**Uneven pod hardening:**
- Risk: genbuild and the migration Job set no `securityContext`; the Collector sets pod-level user only. Images are pinned by tag, not digest.
- Files: `charts/genbuild/templates/job.yaml`, `charts/clickhouse-app/templates/migrate.yaml`, `charts/collector/templates/collector.yaml`, `Dockerfile`
- Recommendations: apply `gbj.securityContext` equivalents. The migration Job also passes the password as a process argument; use the client's environment variable instead. [Code]

**Local secret-bearing files:** `terraform/envs/kind/kubeconfig` and `terraform/envs/kind/terraform.tfstate` exist on disk and are ignored by `.gitignore` and untracked. They were not opened. [Run]

## Performance Bottlenecks

No load test results exist in the repo, so all of these are unmeasured.

**Serialized offset commits:**
- Problem: each batch does two synchronous commits, and `franz-go` allows one `CommitOffsetsSync` at a time per client.
- Files: `internal/consume/consumer.go` (`Commit`)
- Cause: all partition workers queue behind each other. [Code, including library source]
- Improvement path: measure first; coalesce commits across partitions if it dominates.

**Single-threaded decode in the poll loop:**
- Files: `internal/consume/consumer.go` (`dispatch`)
- Improvement path: decode in the partition worker.

**Connection pool smaller than the partition count:**
- Files: `internal/chwriter/chwriter.go`
- Cause: no pool options are set; the client default is 10 open connections, while one replica may run 12 workers. [Code]
- Improvement path: set `MaxOpenConns` explicitly.

**Slow DLQ publishing:**
- Files: `internal/flush/flusher.go` (`publish`, `reject`)
- Cause: one synchronous produce per record, restarted from the first record on any failure, which also duplicates DLQ entries. [Code]
- Improvement path: produce the batch asynchronously and wait once.

**Freshness query:** `SELECT max(ts)` over `action_requests` in `charts/dashboards/files/pipeline-health.json`; `ts` does not lead the sort key. [Unverified cost]

## Fragile Areas

**Flush protocol and batch boundaries:**
- Files: `internal/flush/batcher.go`, `internal/flush/flusher.go`, `internal/consume/consumer.go`
- Why fragile: exactness depends on the token format, commit metadata format, insert order, validation and sampling all staying the same between the original attempt and the replay. A deploy that changes validation or sampling changes the contents under an old token, so some tables drop the block and others accept new rows. Unrecognized metadata makes `dispatch` return an error and the ingester exits, repeatedly. [Code]
- Safe modification: version the metadata before changing it; change `internal/validate` or `internal/sample` only when no intent is pending.
- Test coverage: good for one consumer. No test rebalances between two consumers.

**Insert error classification:**
- Files: `internal/chwriter/classify.go`
- Why fragile: an allow list of three codes, one matched on message text. An unlisted data error stalls a partition; a wrong entry drains the topic into the DLQ. Client-side append errors always retry. [Code]
- Safe modification: provoke each new code from a real server in `chwriter_integration_test.go`.

**Retention-driven loss is silent:**
- Files: `internal/consume/consumer.go` (`ConsumeResetOffset` to start), `internal/flush/batcher.go`
- Why fragile: if committed offsets fall behind the log start, consumption jumps forward with no log message, metric or SLO effect from the ingester. A batch can then span the gap. [Code]
- Safe modification: compare the first fetched offset with the committed one and count the gap.

**Backpressure ignores undecodable records:**
- Files: `internal/flush/batcher.go` (`Add`, `Full`)
- Why fragile: the pause threshold counts decoded events. Undecodable records count as zero, so a flood of them never pauses fetching while each is published one at a time. Memory can grow to the container limit. [Code]
- Safe modification: bound by records or bytes as well.

**Health probes say nothing about consumption:**
- Files: `cmd/ingester/main.go`
- Why fragile: `/healthz` always succeeds, and `ready` is set right after the client is constructed, without contacting Kafka. A stuck insert or commit has no deadline of its own (the ClickHouse client read timeout defaults to 300 s). Fetch errors are only logged. [Code]
- Safe modification: add a last-successful-flush gauge and per-flush timeouts.

**Replay operation:**
- Files: `cmd/replay/main.go`, `internal/replay/kafka.go`, `charts/ingester/templates/replay-job.yaml`, `runbooks/alerts.md`
- Why fragile: "run one at a time" is not enforced. A batch both dead-lettered and later inserted can be counted twice (documented). The runbook says to set `replay.enabled`, but under Argo CD self-heal the change has to go through Git. `NewKafkaSource` does not check `starts.Error()`. A record that expires mid-run may leave `Next` waiting. [Code; last two effects Unverified]
- Safe modification: always dry-run first.

## Scaling Limits

**Collector sending queue:**
- Current capacity: 2 GiB volume, `retry_on_failure.max_elapsed_time: 30m`, `queue_size` not set.
- Limit: the default `queue_size` is, to my knowledge, 1,000 requests. With 200 ms batches that could fill within minutes of a Kafka outage, far short of 30 minutes. [Unverified]
- Silent-loss risk: the `batch` processor sits before the exporter, so a full queue may show only as `otelcol_exporter_enqueue_failed_log_records`. No alert or SLO rule uses that metric, although `internal/metrics/usage_test.go` lists it. [Code for the missing rule; Unverified for Collector behavior]
- Scaling path: set `queue_size` and the sizer explicitly, add enqueue failures to `gbj:lost_ratio` and the drop alert, then test with a Kafka outage. One Collector replica is also a single point of failure.

**Kafka disk:**
- Current capacity: 12 partitions x 256 MiB plus a 1 GiB DLQ on a 5 GiB volume, one broker, replication 1.
- Limit: little headroom. The DLQ can be trimmed by size before its 30 days. Compose sets no DLQ retention. [Code]
- Scaling path: larger volume; 3 brokers for failure tests.

**Ingester memory:**
- Current capacity: 768 MiB limit; pause at 40,000 buffered events per partition.
- Limit: up to 480,000 events plus raw payloads if one replica holds all 12 partitions. [Unverified whether this exceeds the limit]
- Scaling path: a global buffer budget.

**ClickHouse:** single node, 5 GiB volume, 2 GiB memory limit (`charts/clickhouse-app/values.yaml`). Counters are kept 13 months and depend on repo cardinality, which is unbounded.

## Dependencies at Risk

**`github.com/twmb/franz-go` behavior:**
- Risk: the intent protocol overwrites commit metadata through `PreCommitFnContext` and reads it through `OnOffsetsFetched`.
- Impact: a change there breaks replay safety.
- Migration plan: keep `internal/consume/consumer_test.go` as the upgrade gate.

**OpenTelemetry Collector contrib 0.167.0:**
- Risk: the Kafka logs exporter is beta (per `docs/stack.md`), and metric names are pinned by hand.
- Impact: alerts silently stop matching after an upgrade; the test checks a hardcoded list, not a running Collector.
- Migration plan: re-read the metric names on every version change.

No vulnerability scan was run on `go.mod`.

## Missing Critical Features

**CI:** none in the repo. Nothing runs tests, builds the image or renders charts on push.

**Designed alerts not implemented** (`charts/ingester/files/alerts.yaml` against `docs/design.md` section 7): lag approaching retention, ClickHouse parts pressure, broker disk, freshness, and disk alerts. The freshness SLO has no rule.

**Consumer lag alert threshold:** `GbjConsumerLagHigh` fires on more than 500 records, without regard to rate or retention; records held for up to 5 s before commit count as lag. May be noisy at high load. [Unverified]

**Completeness SLI differs from the design:** the rules measure loss at the Collector and rejections only, so retention expiry and undecodable records are not counted.

**Phase 2:** quotas, rate and cardinality limits, cost attribution, game day and autoscaling. `terraform/envs/cloud/` holds only a README.

## Test Coverage Gaps

**Coverage figures** [Run]: `cmd/*` 0%, `internal/chwriter` 17.1% without the integration tag, `consume` 88.7%, `replay` 89.3%, other tested packages 96-100%.

**Rebalance and partition loss:**
- What's not tested: two consumers, revoke during an in-flight flush, pause and resume.
- Files: `internal/consume/consumer.go`
- Risk: double counts or stalls.
- Priority: High

**Deduplication window expiry and long retries:**
- What's not tested: a retry after the token leaves the window.
- Files: `internal/flush/flusher.go`
- Risk: inflated counters.
- Priority: High

**Deployment artifacts:**
- What's not tested: chart rendering, the migration Job, Argo CD sync, alert rule syntax and expressions, dashboard SQL.
- Files: `charts/`, `deploy/argocd/`, `terraform/envs/kind/main.tf`
- Risk: failures appear only on a live cluster.
- Priority: Medium

**ClickHouse behavior:**
- What's not tested by default: everything behind the `integration` tag, which `make test` skips. Each run leaves a `gbj_test_*` database.
- Files: `internal/chwriter/chwriter_integration_test.go`
- Risk: schema or insert-setting regressions pass `make test`.
- Priority: Medium

**Entry point wiring:**
- What's not tested: env handling, metrics server, readiness, flags.
- Files: `cmd/ingester/main.go`, `cmd/replay/main.go`, `cmd/genbuild/main.go`
- Risk: startup regressions.
- Priority: Low

---

*Concerns audit: 2026-12-28*

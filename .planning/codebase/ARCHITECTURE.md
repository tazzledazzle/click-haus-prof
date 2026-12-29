---
last_mapped_commit: 12dbfd1
---
<!-- refreshed: 2026-12-28 -->
# Architecture

**Analysis Date:** 2026-12-28

All paths are relative to `telemetry-ingestion-pipeline/` unless they start with `.planning/`. The map covers the working tree, including uncommitted changes on top of `12dbfd1`.

## System Overview

GBJ is a telemetry ingestion pipeline for Bazel remote cache and execution events.

```text
┌──────────────────┐   OTLP/gRPC logs   ┌──────────────────────────┐
│ genbuild         │ ─────────────────► │ OpenTelemetry Collector  │
│ `cmd/genbuild`   │                    │ `charts/collector`       │
│ `internal/gen`   │                    │ (persistent send queue)  │
└──────────────────┘                    └────────────┬─────────────┘
                                                     │ otlp_proto, acks=all
                                                     ▼
                           ┌─────────────────────────────────────────┐
                           │ Kafka `cache.events.v1` (12 partitions) │
                           │ `charts/kafka`                          │
                           └────────────────────┬────────────────────┘
                                                ▼
┌──────────────────────────────────────────────────────────────────────┐
│ Ingester `cmd/ingester`                                              │
│  `internal/consume`  ──►  `internal/flush`  ──►  `internal/chwriter` │
│  (partitions, rebalance)  (batch, intent,        (dedup inserts)     │
│                            validate, sample)                         │
└───────────┬──────────────────────────────────────────┬───────────────┘
            │ undecodable / rejected                   ▼
            ▼                           ┌──────────────────────────────┐
┌──────────────────────────┐            │ ClickHouse                   │
│ Kafka `cache.events.dlq` │            │ `charts/clickhouse-app`      │
└───────────┬──────────────┘            └──────────────▲───────────────┘
            ▼                                          │
┌──────────────────────────┐   direct inserts          │
│ `cmd/replay`             │ ──────────────────────────┘
│ `internal/replay`        │
└──────────────────────────┘
```

Prometheus scrapes the Collector, ingester, ClickHouse and Kafka exporter. Grafana reads Prometheus and ClickHouse (`charts/dashboards`).

## Component Responsibilities

| Component | Responsibility | File |
|-----------|----------------|------|
| Load generator | Open-loop, seeded synthetic events sent over OTLP | `cmd/genbuild/main.go`, `internal/gen/` |
| Ingester process | Environment config, wiring, `/metrics`, `/healthz`, `/readyz` | `cmd/ingester/main.go` |
| Consumer | One worker per partition, pause/resume, rebalance, offset commit, DLQ publish | `internal/consume/consumer.go` |
| Batcher | Where one partition's batches end; rebuilds saved ranges | `internal/flush/batcher.go` |
| Flusher | Save intent, insert, commit; rejection handling; retry | `internal/flush/flusher.go` |
| Preparation | Validate, count and sample one record's events | `internal/flush/prepare.go` |
| Writer | ClickHouse batch inserts with deduplication tokens | `internal/chwriter/chwriter.go` |
| Error classifier | Allow list of data errors that retrying cannot fix | `internal/chwriter/classify.go` |
| Event contract | The `Event` struct and outcome/method constants | `internal/event/event.go` |
| Wire codec | `Event` to and from OTLP logs | `internal/otlp/otlp.go` |
| Validation | Fixed set of invalidity reasons | `internal/validate/validate.go` |
| Sampling | Deterministic 1-in-N for cache hits | `internal/sample/sample.go` |
| Counters | Hourly aggregation before sampling, deterministic order | `internal/counters/counters.go` |
| Metrics | Prometheus registry for the ingester | `internal/metrics/metrics.go` |
| Replay | DLQ to ClickHouse, skipping tables already written | `internal/replay/replay.go`, `internal/replay/kafka.go` |
| Schema | Tables, materialized view, TTLs, dedup windows | `charts/clickhouse-app/migrations/0001_init.sql` |

## Pattern Overview

**Overall:** Staged streaming pipeline. The Go code is a small ports-and-adapters design centred on `internal/flush`.

**Key Characteristics:**
- `internal/flush` declares the interfaces it needs (`Committer`, `Store`, `DLQ` in `internal/flush/flusher.go`). `internal/consume` and `internal/chwriter` implement them, and `flush` imports neither.
- Delivery from Kafka to ClickHouse is at-least-once, made idempotent by deduplication tokens. Exactness is not claimed upstream of Kafka (`docs/open-questions.md`, Q1).
- Every decision that shapes inserted data (validation, sampling, aggregation order) is a pure function of the input, so retries and replays produce the same blocks.
- The ingester holds no local state. Recovery state lives in Kafka commit metadata.

## Layers

**Entry points:**
- Purpose: Parse flags/env, construct adapters, run until a signal
- Location: `cmd/`
- Contains: `package main` only
- Depends on: `internal/*`
- Used by: `Dockerfile`, `Makefile`, Helm charts

**Adapters (I/O):**
- Purpose: Talk to Kafka, ClickHouse, OTLP, Prometheus
- Location: `internal/consume`, `internal/chwriter`, `internal/otlp`, `internal/metrics`, `internal/replay/kafka.go`
- Depends on: `internal/flush` types, `internal/event`, third-party clients
- Used by: `cmd/`

**Protocol core:**
- Purpose: Batch boundaries and the intent/insert/commit protocol
- Location: `internal/flush`
- Depends on: `internal/event`, `internal/counters`, `internal/sample`, `internal/validate`
- Used by: `internal/consume`, `internal/chwriter`, `internal/replay`, `internal/metrics`

**Pure logic:**
- Purpose: Deterministic functions over events
- Location: `internal/validate`, `internal/sample`, `internal/counters`, `internal/gen/gen.go`
- Depends on: `internal/event`
- Used by: `internal/flush`, `internal/replay`, `cmd/genbuild`

**Contract:**
- Location: `internal/event`
- Depends on: standard library only
- Used by: nearly every package

**Deployment and operations:**
- Purpose: Run and observe the pipeline
- Location: `charts/`, `deploy/`, `terraform/`, `runbooks/`

## Data Flow

### Primary Request Path

1. `gen.Run` schedules invocations on a time-based schedule and drops when its queue is full (`internal/gen/run.go:29`, started at `cmd/genbuild/main.go:42`).
2. Events are grouped by resource into OTLP logs (`internal/otlp/otlp.go:30`) and exported over gRPC.
3. The Collector runs `otlp` -> `memory_limiter` -> `batch` -> `kafka`, partitioning by resource attributes (`charts/collector/files/config.yaml`).
4. `Consumer.Run` polls and calls `dispatch` per partition (`internal/consume/consumer.go:108`, `:142`).
5. `dispatch` decodes each record with the injected `Decoder` (`otlp.Decode`), marks failures `Undecodable`, adds them to the partition's `Batcher`, and pauses the partition when `Full()`.
6. The partition worker takes a due batch: 20,000 events or 5 s (`internal/consume/consumer.go:198`, policy set in `cmd/ingester/main.go`).
7. `Flush` commits `b.First` with metadata `end=<End>`, the saved intent (`internal/flush/flusher.go:78`).
8. Undecodable records are published to the DLQ; the rest go through `Prepared.Add` (`internal/flush/prepare.go:27`).
9. `insert` writes `action_counters`, then `action_requests`, then `dead_letter_events`, all with token `topic:partition:first:end` (`internal/flush/flusher.go:130`).
10. `action_latency_hourly_mv` fills `action_latency_hourly` from `action_requests`.
11. `Flush` commits `End+1` with empty metadata, then reports `Stats` to metrics.

### Crash recovery

1. On assignment, `onOffsetsFetched` captures the committed offset and metadata (`internal/consume/consumer.go:255`).
2. `ParseIntent` reads `end=N` (`internal/flush/batcher.go:51`).
3. `Batcher.replay` waits for exactly that range and ignores size, age and backpressure (`internal/flush/batcher.go:121`).
4. The rebuilt batch has the same token, so ClickHouse drops blocks it already has.

### Rejected batch

1. `chwriter.classify` wraps an allow-listed server error with `flush.Rejected` (`internal/chwriter/classify.go:22`).
2. `Flusher.reject` publishes every decodable record to the DLQ with headers `source`, `token`, `reason`, `inserted` (`internal/flush/flusher.go:159`, `internal/consume/consumer.go:312`).
3. The offset is committed and consumption continues.

### Dead-letter replay

1. `replay.NewKafkaSource` reads from the last acknowledged position to the end offsets captured at start (`internal/replay/kafka.go:23`).
2. `Replayer.one` decodes and prepares each record, and inserts with token `replay:<source>`, skipping tables listed in `inserted` (`internal/replay/replay.go:60`).
3. It is a dry run unless `-apply`; it stops at the first record it cannot handle unless the error is a rejection and `-skip-rejected` is set.

**State Management:**
- Durable: Kafka offsets and commit metadata, the Collector `file_storage` queue, ClickHouse volumes.
- In memory: per-partition `Batcher` and committed state inside `Consumer`, discarded on revoke.

## Key Abstractions

**Batch and token:**
- Purpose: An inclusive offset range of one partition with a stable identity
- Examples: `internal/flush/batcher.go`
- Pattern: Idempotency key `topic:partition:first:end`

**Store / Committer / DLQ:**
- Purpose: The side effects the flush protocol needs
- Examples: `internal/flush/flusher.go`; implemented by `chwriter.Writer` (Store) and `consume.Consumer` (Committer, DLQ)
- Pattern: Consumer-defined interfaces, faked in `internal/flush/flusher_test.go`

**Batcher:**
- Purpose: Pure, non-thread-safe boundary decision; time is passed in
- Examples: `internal/flush/batcher.go`
- Pattern: State machine guarded by the caller's `worker.mu`

**Observer:**
- Purpose: Report flush outcomes without coupling `consume` to Prometheus
- Examples: `internal/consume/consumer.go`, implemented by `internal/metrics/metrics.go`
- Pattern: Optional callback interface

**Source:**
- Purpose: Iterate and acknowledge dead letters
- Examples: `internal/replay/replay.go`, `internal/replay/kafka.go`
- Pattern: Interface with Kafka and test implementations

## Entry Points

**genbuild:**
- Location: `cmd/genbuild/main.go`
- Triggers: `make bench`, or the Job in `charts/genbuild` (run by hand)
- Responsibilities: Send a constant-rate, seeded load and print sent/dropped/failed totals

**ingester:**
- Location: `cmd/ingester/main.go`
- Triggers: `make ingester`, the Deployment in `charts/ingester`, the image `ENTRYPOINT`
- Responsibilities: Open ClickHouse, serve metrics and probes on `:9090`, run the consumer

**replay:**
- Location: `cmd/replay/main.go`
- Triggers: `go run ./cmd/replay`, or `replay.enabled` on `charts/ingester`
- Responsibilities: Dry-run or apply dead-letter replay

**GitOps root:**
- Location: `deploy/argocd/root-app.yaml`
- Triggers: `make argo-up` (Terraform in `terraform/envs/kind/main.tf`)
- Responsibilities: App of apps over `deploy/argocd/apps/`, ordered by sync wave: operators and monitoring (-3), Kafka and ClickHouse (-2), Collector and ingester (0), dashboards (1), genbuild (2, manual sync)

## Architectural Constraints

- **Threading:** One poll goroutine in `Consumer.Run` decodes and dispatches without blocking on inserts. One goroutine per assigned partition batches and flushes. `worker.mu` guards the batcher and pause flag; `Consumer.mu` guards the worker and offset maps.
- **Rebalance:** `kgo.BlockRebalanceOnPoll` keeps callbacks out of dispatch; revoke cancels the affected workers and waits for them. An in-flight flush is abandoned, not drained.
- **Commit ownership:** `Committer.Commit` must fail if the consumer no longer owns the partition.
- **Dedup window:** 10,000 inserts per table (`0001_init.sql`). Replays of a token are only dropped inside that window.
- **Insert settings:** `async_insert=0`, `insert_deduplication_token` and `deduplicate_blocks_in_dependent_materialized_views=1` are set on every insert in `internal/chwriter/chwriter.go`.
- **Determinism:** Changing validation, `sample.Decide`, `SampleRate`, counter ordering or batch cutting while intents are outstanding changes what a retried token contains.
- **Record size:** `send_batch_max_size` in the Collector config bounds Kafka record size.
- **Global state:** No mutable package-level state. Package-level values are constants, `ErrRejected`, and the generator's read-only `mnemonics` table.
- **Circular imports:** None.
- **Replicas:** Useful ingester replicas are capped at the topic partition count. Run one replay at a time.
- **Network:** The NetworkPolicy in `charts/ingester/templates/ingester.yaml` limits ingester and replay egress to DNS, Kafka 9092 and ClickHouse 9000. A new dependency needs a new rule.

## Anti-Patterns

The first is a hazard the design rules out; the others are present in the code.

### Copying dead letters back to the main topic

**What happens:** Records from `cache.events.dlq` are re-produced to `cache.events.v1`.
**Why it's wrong:** New offsets give new tokens, so tables that already hold the batch count it twice.
**Do this instead:** Use `cmd/replay`, which skips the tables in the `inserted` header (`internal/replay/replay.go`).

### Duplicated wiring and insert sequence

**What happens:** `SampleRate: 20`, the environment variable defaults and `chwriter.Options` setup are repeated in `cmd/ingester/main.go` and `cmd/replay/main.go`. The three-table insert step list is repeated in `internal/flush/flusher.go` and `internal/replay/replay.go`.
**Why it's wrong:** A change to one side makes ingest and replay disagree.
**Do this instead:** Change both together, or move the shared value or list into `internal/flush`.

### Unused fatal channel

**What happens:** `Consumer.fatal` in `internal/consume/consumer.go` is created and read in `Run`, but nothing sends to it.
**Why it's wrong:** It suggests workers can stop the consumer, and they cannot.
**Do this instead:** Do not rely on it. A new worker-fatal condition must add the send, and `Run` only checks the channel after `PollFetches` returns.

### Widening the rejection allow list loosely

**What happens:** Not present; `internal/chwriter/classify.go` lists only row-caused errors.
**Why it's wrong:** Classifying a setup error (missing table, auth) as `ErrRejected` drains the topic into the DLQ.
**Do this instead:** Add an error code only if it depends on the rows, and cover it in `internal/chwriter/classify_test.go` and the integration test.

## Error Handling

**Strategy:** Retry everything that might succeed later; dead-letter only data that never can; never drop a valid event in the ingester.

**Patterns:**
- Wrap with context: `fmt.Errorf("insert %s: %w", step.name, err)`.
- `flush.ErrRejected` / `flush.Rejected(err)` marks permanent data errors; test with `errors.Is`.
- `FlushWithRetry` retries the same batch with jittered exponential backoff (100 ms doubling to 30 s) until the context ends.
- Invalid events become `dead_letter_events` rows with a reason; undecodable records and rejected batches go to the DLQ topic.
- Invalid commit metadata stops the ingester (`Consumer.worker`).
- `main` delegates to `run() error` in `cmd/ingester` and `cmd/replay`, logs with `slog.Error` and exits 1. A metrics listener failure also exits.

## Cross-Cutting Concerns

**Logging:** `log/slog` default logger with key/value pairs. `cmd/replay` and `cmd/genbuild` print summaries with `fmt`.
**Metrics:** `gbj_*` metrics in `internal/metrics/metrics.go`, reported only after a successful commit (except flush errors). Alerts and SLO rules are in `charts/ingester/files/alerts.yaml`, each with a section in `runbooks/alerts.md`. `internal/metrics/usage_test.go` checks that dashboards and alerts name real `gbj_*` and `otelcol_*` metrics.
**Validation:** `internal/validate.Reason`; values are metric labels, so the set is small and fixed. Tenant defaults to `unknown` before validation.
**Authentication:** None between clients, Collector and Kafka (plaintext, local use). ClickHouse uses a username and a password from the environment or a Kubernetes Secret. Tenant identity is trusted input.

---

*Architecture analysis: 2026-12-28*

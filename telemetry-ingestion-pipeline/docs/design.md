# GBJ Pipeline: Design and Architecture

Status: draft, 2026-12-28. Companions: [stack](stack.md), [pitfalls](pitfalls.md), [open questions](open-questions.md).

GBJ is a telemetry ingestion pipeline for Bazel remote cache and execution events. A Go generator emits OTLP logs, an OpenTelemetry Collector publishes them to Kafka, and a Go ingester writes them to ClickHouse. It is a portfolio slice of a larger Bazel cache dashboard; the generator stands in for real Bazel traffic.

## 1. Goals and requirements

**Phase 1: pipeline**

- Generate deterministic synthetic cache events at a configurable, open-loop rate.
- Carry them through Collector, Kafka and ingester into ClickHouse.
- Keep exact counters, sampled raw rows and hourly rollups.
- Deploy with Helm and Argo CD on a kind cluster created by Terraform.
- Publish throughput, latency, a cost-per-million-events model and a log of what broke at each rate.

**Phase 2: operations** (outlined in section 9)

- Per-tenant quotas, rate limits, cardinality limits and cost attribution.
- SLOs with burn-rate alerts and one runbook per alert.
- A game day, a postmortem and one automated operation.

**Non-functional**

- A slow or broken pipeline never blocks a client. When buffers are full, data is dropped and counted.
- Delivery is at-least-once from Kafka to ClickHouse. A crash or rebalance in the ingester does not inflate counts.
- Every drop, retry and lag is a metric.

The "no inflated counts" guarantee starts at Kafka. A duplicate created before Kafka (a client or Collector retry) is a separate record and is counted twice. See [open question Q1](open-questions.md).

## 2. Scale (assumptions until measured)

| Quantity | Estimate | Basis |
|---|---|---|
| Events per day | ~500 million | 100,000 builds x ~5,000 actions, one event per action |
| Average rate | ~5,800 events/s | |
| Benchmark peak | 50,000 events/s | Roughly 8x burst |
| OTLP size per event | ~300 bytes | Guess; measure in the first spike |
| Kafka ingress at peak | ~15 MB/s uncompressed, ~54 GB/h | From the two rows above |
| Stored detail rows | ~120 million/day | All non-hits plus 1 in 20 hits, at an 80% hit share |
| ClickHouse storage | ~3 GB/day compressed | ~25 bytes per row, unmeasured |

## 3. Architecture

```mermaid
flowchart LR
  G[genbuild<br/>Go load generator] -- OTLP/gRPC logs --> C[OTel Collector<br/>memory_limiter, batch,<br/>persistent queue]
  C -- produce, acks=all --> K[(Kafka<br/>cache.events.v1)]
  K -- consumer group --> I[Go ingester<br/>decode, validate, count,<br/>sample, batch]
  I -- native protocol --> CH[(ClickHouse)]
  I -- undecodable records --> D[(Kafka DLQ)]
  P[Prometheus] -. scrape .-> G & C & K & I & CH
  GF[Grafana] --> P
  GF --> CH
```

### Where data is safe

| Stage | Held in | Lost if |
|---|---|---|
| Generator to Collector | SDK memory queue | Queue overflows or process dies. Counted by the generator |
| Collector | Persistent sending queue on a PVC | Queue full, retries exhausted, or disk lost |
| Kafka | Replicated log | Retention expires before the ingester reads it |
| Ingester | Nothing durable | Nothing: offsets are committed only after the insert |
| ClickHouse | MergeTree on a PVC | Disk lost (single node) |

The Collector must use the `file_storage` extension for its sending queue. Without it, the queue lives in memory and a restart loses it.

## 4. Event contract

One OTLP log record per cache or execution request. Changes are additive; a breaking change gets a new topic (`cache.events.v2`).

| OTLP location | Field | Notes |
|---|---|---|
| Resource | `tenant.id` | Required. Missing means `unknown` |
| Resource | `bazel.invocation_id` | UUID; also spreads load across partitions |
| Resource | `bazel.instance`, `vcs.repo` | Empty repo means unattributed |
| Log timestamp | event time | |
| Attribute | `request_id` | Unique within an invocation |
| Attribute | `mnemonic`, `method`, `outcome` | `outcome`: hit, miss, executed, error |
| Attribute | `blob_size`, `latency_ms`, `queue_ms` | `queue_ms` is omitted when not reported |

## 5. Components

### Generator (`cmd/genbuild`)

- Open-loop scheduler with staged rates (ramp, hold, spike, recover), seeded for repeatable runs.
- Zipf repo distribution, log-normal actions per build and blob sizes, per-mnemonic hit ratios.
- Fault injection: duplicates, invalid records, missing repo, and in phase 2 a flooding tenant.
- Bounded export queue. On overflow it drops and increments `gen_dropped_events_total`.
- Records the true event count per tenant and outcome, so a run can be reconciled against ClickHouse.

### Collector

Pipeline: `otlp` receiver, `memory_limiter`, `batch`, `kafka` exporter.

- `producer.required_acks: -1` and `producer.compression: zstd`.
- `logs.partition_logs_by_resource_attributes: true`, so the key is a hash of tenant, invocation and repo attributes.
- Set `batch.send_batch_max_size` so that a Kafka record stays under `max_message_bytes` (1,000,000 bytes, measured before compression).
- Set `retry_on_failure.max_elapsed_time` on purpose. It decides how long a Kafka outage can last before data is discarded.

### Kafka

- Topic `cache.events.v1`, 12 partitions, retention set by both time (24 h) and size.
- Benchmarks and the game day use 3 brokers, replication factor 3, `min.insync.replicas=2`. Day-to-day development may use 1 broker.
- Topic `cache.events.dlq` for records that cannot be decoded.

### Ingester (`cmd/ingester`)

A Deployment (it holds no local state), 2 replicas by default, at most one per partition.

1. Fetch records and decode OTLP.
2. Validate each event. Invalid events go to `dead_letter_events` with a reason; undecodable records go to the DLQ topic.
3. Aggregate counters before sampling.
4. Sample: keep every miss, execution and error; keep a hit when `hash(invocation_id, request_id) % N == 0`, storing `sample_rate = N`.
5. Insert counters and detail rows with a deduplication token.
6. Commit offsets after both inserts succeed.

**Backpressure.** The ingester holds a bounded number of in-flight batches. When ClickHouse is slow or down, it pauses its partitions and keeps polling so that it stays in the group. The backlog stays in Kafka as lag. The ingester never drops valid events.

**Rebalance.** On partition revoke, finish or abandon the in-flight batch before giving up the partition. Commit only what was inserted.

Packages: `internal/consume`, `internal/decode`, `internal/validate`, `internal/sample`, `internal/counters`, `internal/flush`, `internal/chwriter`, `internal/metrics`.

### Flush boundaries (decided: save the intent)

A replayed batch is dropped only if it has the **same token and contents** as the original. The token is `topic:partition:first_offset:last_offset`, so a restarted consumer must cut the batch at the same offsets. Time-based flushing does not do that by itself.

Implemented in `internal/flush`. Until a saved range has been rebuilt, size and age limits and backpressure are ignored for that partition.

| Strategy | How | Cost |
|---|---|---|
| A. Save the intent (chosen) | Before inserting, commit the start offset with the end offset in the commit metadata. On restart, rebuild exactly that range | One extra commit per batch |
| B. Aligned windows | Cut at multiples of N offsets | No extra commit, but no time-based flush, so quiet partitions stall |
| C. Accept duplicates | Flush whenever; rely on `ReplacingMergeTree` | Counters can double-count, which breaks a requirement |

Batches are per partition. At 50,000 events/s across 12 partitions, each partition receives about 4,200 events/s, so a 5 s maximum wait gives inserts of about 20,000 events and 2.4 inserts/s per table.

### Rejected batches (decided: dead-letter and move on)

A batch that can never be inserted is published to `cache.events.dlq`, record by record, and its offset is committed. Only errors caused by the rows themselves count:

- a violated `CHECK` constraint
- a value out of range
- more partitions in one insert block than the server allows

Everything else retries, including unrecognized errors, missing tables and authentication failures. Those affect every batch, and dead-lettering them would empty the topic into the DLQ. Client-side conversion errors also retry, because schema drift causes them for every batch.

Each DLQ record keeps the original value and has these headers: `source`, `token`, `reason` and `inserted`. `inserted` lists the tables that already hold the batch.

**Replaying is not automatic, and copying records back to the main topic is not safe.** They get new offsets, so new tokens, and every table listed in `inserted` counts them again. A replay tool must skip those tables. A crash between publishing and committing can also leave DLQ copies of a batch that was later inserted.

The DLQ has finite retention. Alert on any rejection, and fix and replay before the records expire.

## 6. ClickHouse

Versioned SQL in `schema/migrations/`, applied by an idempotent Job. `tenant` leads every sort key.

```sql
CREATE TABLE IF NOT EXISTS action_requests
(
    ts            DateTime64(3) CODEC(DoubleDelta, ZSTD),
    tenant        LowCardinality(String),
    invocation_id UUID,
    request_id    UInt64,
    instance      LowCardinality(String),
    repo          LowCardinality(String),
    mnemonic      LowCardinality(String),
    method        LowCardinality(String),
    outcome       Enum8('hit' = 1, 'miss' = 2, 'executed' = 3, 'error' = 4),
    blob_size     UInt64 CODEC(T64, ZSTD),
    latency_ms    UInt32,
    queue_ms      Nullable(UInt32),
    sample_rate   UInt16
)
ENGINE = ReplacingMergeTree
PARTITION BY toDate(ts)
ORDER BY (tenant, repo, instance, mnemonic, toStartOfHour(ts), invocation_id, request_id)
TTL toDateTime(ts) + INTERVAL 30 DAY
SETTINGS non_replicated_deduplication_window = 10000;

CREATE TABLE IF NOT EXISTS action_counters
(
    hour     DateTime,
    tenant   LowCardinality(String),
    instance LowCardinality(String),
    repo     LowCardinality(String),
    mnemonic LowCardinality(String),
    method   LowCardinality(String),
    outcome  Enum8('hit' = 1, 'miss' = 2, 'executed' = 3, 'error' = 4),
    cnt      UInt64,
    bytes    UInt64
)
ENGINE = SummingMergeTree((cnt, bytes))
PARTITION BY toDate(hour)
ORDER BY (tenant, repo, instance, mnemonic, method, outcome, hour)
TTL hour + INTERVAL 13 MONTH
SETTINGS non_replicated_deduplication_window = 10000;

CREATE TABLE IF NOT EXISTS action_latency_hourly
(
    hour     DateTime,
    tenant   LowCardinality(String),
    repo     LowCardinality(String),
    mnemonic LowCardinality(String),
    outcome  Enum8('hit' = 1, 'miss' = 2, 'executed' = 3, 'error' = 4),
    q        AggregateFunction(quantilesTDigestWeighted(0.5, 0.95, 0.99), UInt32, UInt16)
)
ENGINE = AggregatingMergeTree
ORDER BY (tenant, repo, mnemonic, outcome, hour)
TTL hour + INTERVAL 13 MONTH
SETTINGS non_replicated_deduplication_window = 10000;

CREATE MATERIALIZED VIEW IF NOT EXISTS action_latency_hourly_mv TO action_latency_hourly AS
SELECT toStartOfHour(ts) AS hour, tenant, repo, mnemonic, outcome,
       quantilesTDigestWeightedState(0.5, 0.95, 0.99)(latency_ms, sample_rate) AS q
FROM action_requests
GROUP BY hour, tenant, repo, mnemonic, outcome;
```

Also: `dead_letter_events` (MergeTree, 7-day TTL, hidden from Grafana viewers). An `invocations` table is deferred until [Q5](open-questions.md) is answered.

**Insert settings**, set explicitly on every insert: `async_insert = 0`, `insert_deduplication_token`, `deduplicate_blocks_in_dependent_materialized_views = 1`.

**Query rules**

- Counts and hit rate come from `action_counters`, always with `sum(cnt)` and `GROUP BY`.
- Hit rate is `hit / (hit + miss)` over `GetActionResult` events (proposed; see [Q3](open-questions.md)).
- Percentiles come from the rollup, weighted by `sample_rate`.
- Exact row-level reads use `FINAL`.

## 7. Observability

| Source | Key signals |
|---|---|
| Generator | sent, dropped, export latency, current stage |
| Collector | accepted and refused log records, send failures, queue size against capacity |
| Kafka | consumer lag (offsets and seconds), under-replicated partitions, broker disk |
| Ingester | rows by result and reason, batch size, insert duration and errors, rebalances, age of the oldest uncommitted record |
| ClickHouse | active parts per partition, merges, inserted rows, disk, newest row age |

**SLOs**

| SLO | SLI | Target |
|---|---|---|
| Completeness | events written to ClickHouse or dead-lettered / events accepted by the Collector | 99.9% |
| Freshness | share of time the newest row is less than 60 s old while load is running | 99% |

Page on fast burn (14x over 1 h and 5 min); ticket on slow burn (6x over 6 h and 30 min). Sampling is not loss: completeness is measured before sampling.

**Alerts:** consumer lag high; lag approaching retention (page); Collector dropping or refusing (page); insert failures (page); parts pressure; dead-letter spike; broker disk filling.

**Dashboards**, stored as JSON in the repo: pipeline health, cache analytics, load-test run, SLO. Pipeline health includes a data-freshness panel so a silent pipeline is visible.

## 8. Deployment

**Ownership boundary.** Terraform creates the cluster, installs Argo CD and applies one root Application. Argo CD owns everything else.

| Wave | Applications |
|---|---|
| -3 | Strimzi operator, ClickHouse operator, kube-prometheus-stack |
| -2 | Kafka cluster and topics, ClickHouse installation |
| -1 | Schema migration Job |
| 0 | OTel Collector, ingester |
| 1 | Dashboards |
| manual | genbuild load runs |

```text
cmd/{genbuild,ingester}   internal/...
schema/migrations/        grafana/dashboards/
charts/{kafka,collector,ingester,genbuild,clickhouse-app,dashboards}/
deploy/argocd/            deploy/env/kind/
terraform/{modules,envs/kind,envs/cloud}
runbooks/   Makefile
```

`envs/cloud` stays empty until phase 1 is done.

## 9. Phase 2 outline

| Capability | Approach |
|---|---|
| Tenant identity | `tenant.id` resource attribute, set from an authenticated credential at the Collector once tenants are untrusted |
| Rate limits | Per tenant at the Collector or generator edge, so a flood is stopped before it reaches Kafka |
| Quotas | Daily event and byte budgets checked in the ingester; over-quota detail rows are shed, counters kept |
| Cardinality limits | Per-tenant cap on distinct repos and mnemonics; overflow values become `__other__` |
| Cost attribution | Per tenant: events received, bytes on Kafka, rows and bytes stored, priced by the cost model |
| Game day | Kill an ingester mid-load, kill a broker, fill the ClickHouse disk, flood one tenant |
| Toil automation | Autoscale the ingester on consumer lag (KEDA), capped at the partition count. Confirm after the game day |

## 10. Proof plan

**Cost model**

```text
cost per million events = monthly (compute + block storage + network) / (monthly events / 1,000,000)
```

State the price source, date, region, utilization assumption and replication factor. Laptop results feed the sizing inputs; the prices are modeled, not billed.

**Benchmarks:** maximum sustained rate per replica count; end-to-end latency (event time to queryable) p50/p99; insert size 1k/10k/50k; codec bytes per row; two sort keys on three real queries.

**Milestones**

1. Spike: generator to Collector to Kafka to a console consumer; measure bytes per event.
2. Ingester and schema on Docker Compose, with crash and replay tests.
3. Terraform, Helm, Argo CD, dashboards.
4. Load tests, "what broke" log, cost model.
5. Phase 2.

**Phase 1 is done when**

- `make kind-up` builds the stack from a clean machine.
- The target rate is sustained with bounded lag and zero drops.
- Killing an ingester under load leaves counter totals equal to the number of records on the topic.
- Differences between generator totals and ClickHouse totals are explained by counted drops and injected faults.
- The README leads with results, a dashboard screenshot and the "what broke" log.

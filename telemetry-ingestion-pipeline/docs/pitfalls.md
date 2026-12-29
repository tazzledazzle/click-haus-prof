# GBJ Pipeline: Pitfalls

Each entry gives the failure, the guard and how to prove the guard works. Companions: [design](design.md), [stack](stack.md), [open questions](open-questions.md).

## Data loss

| Pitfall | Guard | Test |
|---|---|---|
| The Kafka exporter defaults to `required_acks: 1`, so a broker failover can lose acknowledged data | Set `-1`; 3 brokers with `min.insync.replicas=2` for failure tests | Kill the partition leader under load and reconcile counts |
| The exporter's sending queue is in memory by default | Back it with `file_storage` on a PVC | Restart the Collector while Kafka is down |
| Retries stop after `max_elapsed_time` (default 300 s) and the data is discarded | Choose the value deliberately; alert on send failures | 10-minute Kafka outage |
| Lag outlives Kafka retention and records vanish without an error | Alert when lag age passes half of retention; size-based retention is the likelier trigger under load | Stop the ingester with a small retention limit |
| Records larger than `max_message_bytes` are rejected | Cap the Collector batch size | Send an invocation with very large events |
| Offsets auto-committed before the insert succeeds | Disable auto-commit | Kill the ingester between fetch and insert |

| A setup error is treated as bad data, and the whole topic drains into the DLQ, which then expires | Allow list of data errors; everything else retries | Point the ingester at a database with no tables |
| Dead-lettered records expire before anyone replays them | Alert on every rejection; give the DLQ its own longer retention | Reject a batch and check the alert |

## Duplicates and wrong numbers

| Pitfall | Guard | Test |
|---|---|---|
| A replay cuts batches at different offsets, so the token changes and counters double | Persist the intended range ([design, flush boundaries](design.md)) | Kill between insert and commit; compare totals |
| Client or Collector retries put the same event on Kafka twice. Offset tokens cannot detect it | Measure it; decide in [Q1](open-questions.md) | Fault-inject duplicates and compare |
| The dedup window is counted in inserts, not time. At 12 inserts/s, 1,000 lasts about 83 s | Use 10,000 and recompute when the flush rate changes | Replay just inside and just outside the window |
| `non_replicated_deduplication_window` defaults to 0, so tokens do nothing | Set it on every target table, including view targets | Insert the same token twice |
| `async_insert` is on by default from ClickHouse 26.2 and changes how inserts deduplicate | Set `async_insert = 0` | Assert the setting in an integration test |
| Materialized view targets receive a retried insert again | Keep view deduplication on and give targets a window | Replay and check the rollup |
| `ReplacingMergeTree` removes duplicates only at merge time, and the latency view has already counted them | `FINAL` for exact row reads; accept the effect on percentiles | Count before and after `OPTIMIZE ... FINAL` |
| Reading `SummingMergeTree` rows without aggregating | Always `sum` with `GROUP BY` | Dashboard query review |
| One action produces both a lookup miss and an execution event, which skews the hit-rate denominator | Define hit rate over lookups only ([Q3](open-questions.md)) | Generator truth against query |
| Percentiles from sampled rows treated as exact | Weight by `sample_rate`; label the panel | Compare with an unsampled run |

## Throughput and stability

| Pitfall | Guard |
|---|---|
| Many small inserts create too many parts, and ClickHouse delays then rejects inserts | Minimum batch age; alert on parts per partition |
| A slow insert blocks polling, the consumer is evicted and a rebalance loop starts | Pause partitions, keep polling, bound in-flight batches |
| More ingester replicas than partitions sit idle | Cap autoscaling at the partition count |
| Partitioning by tenant alone puts a flooding tenant on one partition and delays everyone sharing it | Key on tenant plus invocation; enforce limits before Kafka |
| Hashed keys spread a tenant across replicas, so per-replica quota state is partial | Use a shared counter or divide the limit by assigned partitions |
| High-cardinality values (invocation ID, repo) used as Prometheus labels | Keep them in ClickHouse; bound tenant labels |
| Kafka, Collector queue and ClickHouse fill the same laptop disk | Size limits on each; disk alerts |

## Deployment

| Pitfall | Guard |
|---|---|
| Sync waves in an app of apps do not wait for child health unless an `Application` health check is configured in Argo CD | Add the health check when bootstrapping |
| Custom resources synced before their CRDs exist | Operators in an earlier wave |
| Terraform and Argo CD both manage a resource and fight | Terraform stops at the root Application |
| A Helm `post-install` hook becomes an Argo CD sync hook with different timing | Test the migration Job through Argo CD, not only `helm install` |
| ClickHouse's Prometheus endpoint is not enabled | Enable it in the server config and verify the target is up |
| Secrets committed to the GitOps repo | Sealed Secrets or External Secrets |

| Collector metric names differ from what examples show (no `_total` suffix here), so alerts never fire | Read names from a running Collector; a test pins them | Force export failures and query the alert |
| The ClickHouse 26.12 image has no shell, so scripted Jobs cannot start | Call `clickhouse-client` directly | Install the chart on a fresh cluster |

## Benchmarking

| Pitfall | Guard |
|---|---|
| A closed-loop generator hides latency | Open-loop schedule |
| The generator is the bottleneck | Report its CPU and schedule lag; run it at double the target against a no-op sink |
| Generator and pipeline share one machine | Say so next to every number |
| Short runs never reach steady-state merging | Hold each stage long enough for parts to level off, at least 30 minutes for the headline run |
| Synthetic data compresses unrealistically well | Publish the distributions and treat bytes per row as an estimate |

## Project

| Pitfall | Guard |
|---|---|
| Kubernetes work starts before the data path works | Follow the milestones: Compose first |
| Phase 2 never happens | Keep `tenant` in the contract and schema from the start |
| Claims in the README exceed what was tested | State that dedup covers Kafka to ClickHouse, not end to end |

# Development

Needs Go 1.27 and Docker.

```sh
make test          # unit tests, including Kafka behaviour against an in-memory broker
make up            # Kafka, ClickHouse, Collector, topics and schema
make integration   # ClickHouse tests; each run adds a gbj_test_* database
make ingester      # run the ingester (separate terminal)
make bench RATE=5000 DURATION=30s
make query         # counted events by outcome
make down
```

Ports on 127.0.0.1: Kafka 19092, ClickHouse 19000 and 18123, OTLP 14317. Credentials are throwaway local values.

## Layout

| Path | Contents |
|---|---|
| `cmd/ingester`, `cmd/genbuild` | Entry points |
| `internal/flush` | Batch boundaries and the save-intent, insert, commit protocol |
| `internal/consume` | Kafka partitions, backpressure, rebalance, DLQ |
| `internal/chwriter` | ClickHouse inserts with deduplication tokens |
| `internal/otlp` | Event to OTLP logs and back |
| `internal/{validate,sample,counters,gen}` | Pure logic |
| `charts/clickhouse-app/migrations` | ClickHouse schema, also used by Compose and tests |
| `deploy/compose` | Local stack |

## Not built yet

- Prometheus metrics and Grafana dashboards
- Terraform, Helm charts, Argo CD applications, CI and container images
- Generator stages from a config file, fault injection, log-normal invocation sizes
- A tool to replay the dead-letter topic, and an alert on rejections (today they are only logged). See "Rejected batches" in [the design](docs/design.md) before replaying by hand
- Phase 2: quotas, limits, cost attribution, SLOs and runbooks

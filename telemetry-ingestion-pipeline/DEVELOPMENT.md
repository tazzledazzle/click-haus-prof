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
| `cmd/replay`, `internal/replay` | Dead-letter replay |
| `internal/metrics` | Ingester metrics |
| `charts/` | Helm charts, including dashboards and alerts |
| `deploy/argocd` | Argo CD applications |
| `terraform/envs/kind` | Cluster and Argo CD |
| `runbooks/` | One section per alert |

## Kubernetes

Needs kind, Terraform, Helm and kubectl, about 8 GB for Docker and 10 GB of free disk. The cluster has its own kubeconfig at `terraform/envs/kind/kubeconfig`; your current context is not changed.

```sh
make kind-up        # cluster and Argo CD
make kind-install   # everything else, with Helm from the working tree
make grafana
export KUBECONFIG=$PWD/terraform/envs/kind/kubeconfig
helm upgrade --install genbuild charts/genbuild -n gbj --set rate=1000 --set seed=1
make kind-down
```

To deploy through Argo CD instead: push the code, then run `make kind-up kind-load argo-up`. A private repository also needs credentials in Argo CD.

## Replaying dead letters

```sh
CLICKHOUSE_PASSWORD=gbj go run ./cmd/replay          # dry run
CLICKHOUSE_PASSWORD=gbj go run ./cmd/replay -apply
```

It inserts straight into ClickHouse, skipping the tables that already hold each batch, and remembers its position. In the cluster, set `replay.enabled` on the ingester chart. Run one at a time. If the ingester restarted around the time of a rejection, the batch may have been inserted afterwards; check before applying.

## Not built yet

- CI and a published image
- The cloud Terraform environment
- Generator metrics, stages from a config file, fault injection, log-normal invocation sizes
- A load-test dashboard and a freshness alert
- Phase 2: quotas, limits, cost attribution, game day, autoscaling

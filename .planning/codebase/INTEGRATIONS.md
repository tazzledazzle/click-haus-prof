---
last_mapped_commit: 12dbfd1
---

# External Integrations

**Analysis Date:** 2026-12-28

All paths are relative to `telemetry-ingestion-pipeline/`.

## APIs & External Services

No third-party SaaS APIs or vendor SDKs. Every runtime dependency is self-hosted.

**Data path:**

```text
genbuild --OTLP/gRPC--> OTel Collector --> Kafka --> ingester --> ClickHouse
                                             ^           |
                                             |           v
                                          replay <-- DLQ topic
```

**OTLP (ingest interface):**
- gRPC on 4317 (14317 on the host under Compose), logs signal only
  - Client: `go.opentelemetry.io/collector/pdata/plog/plogotlp` over `google.golang.org/grpc` (`cmd/genbuild/main.go`)
  - Auth: none; plaintext
- Attribute contract in `internal/otlp/otlp.go`:
  - Resource: `tenant.id`, `bazel.invocation_id`, `bazel.instance`, `vcs.repo`
  - Record: `request_id`, `mnemonic`, `method`, `outcome`, `blob_size`, `latency_ms`, `queue_ms` (optional)
- Change the attribute keys only in `internal/otlp/otlp.go`; the event type is `internal/event/event.go`.

**Kafka:**
- Client: `github.com/twmb/franz-go` (`internal/consume/consumer.go`, `internal/replay/kafka.go`)
- Connection: `KAFKA_BROKERS`
- Auth: none; plaintext listener (`charts/kafka/templates/kafka.yaml`, `deploy/compose/compose.yaml`)

| Topic | Partitions | Retention (Kubernetes) | Producer | Consumer |
|-------|------------|------------------------|----------|----------|
| `cache.events.v1` | 12 | 24 h, 256 MiB per partition | Collector (`otlp_proto`, zstd, acks all) | group `ingester` |
| `cache.events.dlq` | 1 | 30 days, 1 GiB | ingester | group `gbj-dlq-replay` |

- DLQ records carry the headers `source`, `token`, `reason`, `inserted` (`Publish` in `internal/consume/consumer.go`).
- The ingester disables auto commit and stores flush intent in commit metadata.
- Topic auto-creation is off. Declare new topics in both `charts/kafka/templates/kafka.yaml` and the `topics` service of `deploy/compose/compose.yaml`.

## Data Storage

**Databases:**
- ClickHouse 26.12.10.4, database `telemetry`
  - Connection: `CLICKHOUSE_ADDR`, `CLICKHOUSE_DATABASE`, `CLICKHOUSE_USER`, `CLICKHOUSE_PASSWORD`
  - Client: `github.com/ClickHouse/clickhouse-go/v2`, native protocol, batch API, no ORM, no TLS (`internal/chwriter/chwriter.go`)
  - Insert settings are explicit: `async_insert=0`, `insert_deduplication_token`, `deduplicate_blocks_in_dependent_materialized_views=1`
  - Error classification: `internal/chwriter/classify.go` treats an allow list of error codes as permanent rejections; all others are retried
  - Kubernetes: `ClickHouseInstallation` named `gbj`, one shard, one replica (`charts/clickhouse-app/templates/installation.yaml`)

| Table | Engine | TTL |
|-------|--------|-----|
| `action_requests` | ReplacingMergeTree | 30 days |
| `action_counters` | SummingMergeTree | 13 months |
| `action_latency_hourly` (fed by `action_latency_hourly_mv`) | AggregatingMergeTree | 13 months |
| `dead_letter_events` | MergeTree | 7 days |

- Migrations: `charts/clickhouse-app/migrations/*.sql`, every statement `IF NOT EXISTS`. Applied by the Compose `migrate` service and by the Job in `charts/clickhouse-app/templates/migrate.yaml` (Helm post-install/post-upgrade hook).
- The Compose `migrate` service names `0001_init.sql` explicitly, while the Helm Job globs all `*.sql`. Add each new migration file to `deploy/compose/compose.yaml`.

**File Storage:**
- Local volumes only: Collector persistent queue (`file_storage` at `/var/lib/otelcol`), Kafka and ClickHouse volume claims. No object storage.

**Caching:**
- None

## Authentication & Identity

**Auth Provider:**
- None for application traffic. OTLP and Kafka are unauthenticated.
- ClickHouse uses username and password. The user accepts connections from any address (`charts/clickhouse-app/templates/installation.yaml`).
- Grafana uses its built-in admin login (`deploy/env/kind/values-monitoring.yaml`).
- Argo CD has Dex disabled (`terraform/envs/kind/main.tf`).
- `tenant.id` is taken from the client as sent; see Q6 in `docs/open-questions.md`.

**Network controls:**
- `NetworkPolicy` for the `ingester` and `replay` pods (`charts/ingester/templates/ingester.yaml`): ingress on 9090 from the `monitoring` namespace; egress to DNS, Kafka 9092 and ClickHouse 9000. A new outbound dependency needs an egress rule here.

## Monitoring & Observability

**Error Tracking:**
- None

**Metrics:**
- Prometheus, from kube-prometheus-stack (Kubernetes only; Compose has no Prometheus or Grafana), 24 h retention

| Source | Endpoint | Scrape object |
|--------|----------|---------------|
| ingester (`gbj_*`, Go and process collectors) | `:9090/metrics` | ServiceMonitor in `charts/ingester/templates/ingester.yaml` |
| Collector (`otelcol_*`) | `:8888` | ServiceMonitor in `charts/collector/templates/collector.yaml` |
| ClickHouse | `:9363/metrics` | PodMonitor in `charts/clickhouse-app/templates/installation.yaml` |
| Kafka exporter (consumer lag) | `tcp-prometheus` | PodMonitor in `charts/kafka/templates/kafka.yaml` |

- Collector counter names are queried without a `_total` suffix.
- `genbuild` and `replay` expose no metrics.

**Dashboards:**
- `charts/dashboards/files/`: `cache-analytics.json`, `pipeline-health.json`, `slo.json`, delivered as ConfigMaps to the Grafana sidecar
- Data source UIDs: `prometheus` and `clickhouse` (plugin `grafana-clickhouse-datasource`, unpinned, downloaded when Grafana starts)

**Alerts:**
- `PrometheusRule` built from `charts/ingester/files/alerts.yaml` (pipeline alerts and completeness SLO burn rates)
- Each alert has a section in `runbooks/alerts.md`. Add both together.
- No Alertmanager receivers are configured in this repo.

**Logs:**
- `log/slog` default logger in the commands and `internal/consume`. No log aggregation service.

**Tracing:**
- None

**Health probes:**
- ingester: `/healthz`, `/readyz` on 9090 (`cmd/ingester/main.go`)
- Collector: `health_check` extension on 13133 (`charts/collector/files/config.yaml`)

## CI/CD & Deployment

**Hosting:**
- Local kind cluster only. Namespaces: `gbj`, `monitoring`, `argocd`.

**CI Pipeline:**
- None

**CD:**
- Argo CD app of apps: `deploy/argocd/root-app.yaml` and `deploy/argocd/apps/`, reading branch `main` of `https://github.com/tazzledazzle/click-haus-prof.git`
- `genbuild` has no automated sync
- Direct Helm install is the alternative (`make kind-install`); do not mix it with `make argo-up`

**External download sources** (needed at build or install time):
- Helm repositories: `https://strimzi.io/charts/`, `https://helm.altinity.com`, `https://prometheus-community.github.io/helm-charts`, `https://argoproj.github.io/argo-helm`
- Images: Docker Hub (`apache/kafka`, `clickhouse/clickhouse-server`, `otel/opentelemetry-collector-contrib`, `golang`), `gcr.io/distroless`
- Go modules, the Terraform registry and the Grafana plugin catalog

## Environment Configuration

**Required env vars:**
- `CLICKHOUSE_PASSWORD` for `ingester` and `replay`. All other variables have local defaults (see `STACK.md`).

**Secrets location:**
- No external secret manager.
- Throwaway local passwords are committed in `deploy/compose/compose.yaml`, `Makefile`, `DEVELOPMENT.md`, `charts/clickhouse-app/values.yaml` and `deploy/env/kind/values-monitoring.yaml`.
- In Kubernetes, pods read the `clickhouse-credentials` Secret (key `password`), rendered from chart values. Reference that Secret in new workloads; see `charts/ingester/templates/_helpers.tpl`.
- The kind kubeconfig is written to `terraform/envs/kind/kubeconfig` and is git-ignored, as is Terraform state.

## Webhooks & Callbacks

**Incoming:**
- None

**Outgoing:**
- None

---

*Integration audit: 2026-12-28*

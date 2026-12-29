---
last_mapped_commit: 12dbfd1
---

# Technology Stack

**Analysis Date:** 2026-12-28

All paths are relative to `telemetry-ingestion-pipeline/`, which holds the whole project. The map reflects the working tree, including uncommitted changes on top of `12dbfd1`.

## Languages

**Primary:**
- Go 1.27.5 (`go.mod`) - all application code in `cmd/` and `internal/`
- Module path: `github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline`

**Secondary:**
- ClickHouse SQL - schema in `charts/clickhouse-app/migrations/0001_init.sql`, dashboard queries in `charts/dashboards/files/*.json`
- YAML with Helm templates - `charts/`, `deploy/`
- HCL (Terraform) - `terraform/envs/kind/main.tf`
- PromQL - `charts/ingester/files/alerts.yaml`, `charts/dashboards/files/*.json`
- Make and inline shell - `Makefile`, `deploy/compose/compose.yaml`
- Lua - one Argo CD health check embedded in `terraform/envs/kind/main.tf`

## Runtime

**Environment:**
- Statically linked Go binaries (`CGO_ENABLED=0`)
- Container base: `gcr.io/distroless/static-debian12:nonroot`, UID 65532 (`Dockerfile`). No shell in the image.
- Builder image: `golang:1.27.5`

**Package Manager:**
- Go modules (Go 1.27.5)
- Lockfile: present (`go.sum`)

## Frameworks

**Core:**
- No application framework. Standard library `net/http`, `log/slog`, `flag`, `context` and `signal`.
- OpenTelemetry Collector contrib 0.167.0 - OTLP to Kafka front end (`charts/collector/values.yaml`, `deploy/compose/compose.yaml`)

**Testing:**
- Go standard `testing`, run with `-race` (`make test`)
- `github.com/twmb/franz-go/pkg/kfake` - in-memory Kafka broker (`internal/consume/consumer_test.go`, `internal/replay/kafka_test.go`)
- Build tag `integration` - tests against a real ClickHouse (`internal/chwriter/chwriter_integration_test.go`)

**Build/Dev:**
- Make - task runner (`Makefile`)
- Docker - image build as `gbj:dev`
- Docker Compose - local stack (`deploy/compose/compose.yaml`)
- kind - local Kubernetes cluster named `gbj`
- Terraform `>= 1.5` - cluster and Argo CD bootstrap
- Helm - packaging (`charts/`)
- Argo CD - GitOps delivery (`deploy/argocd/`)

## Key Dependencies

**Critical:**

| Package | Version | Why it matters |
|---------|---------|----------------|
| `github.com/twmb/franz-go` | v1.22.5 | Kafka consumer and producer, manual commits, pause and rebalance (`internal/consume/consumer.go`) |
| `github.com/twmb/franz-go/pkg/kadm` | v1.20.1 | Offset administration for replay (`internal/replay/kafka.go`) |
| `github.com/twmb/franz-go/pkg/kmsg` | v1.15.3 | Raw protocol access for commit metadata (`internal/consume/consumer.go`) |
| `github.com/ClickHouse/clickhouse-go/v2` | v2.53.0 | Native protocol batch inserts with per-query settings (`internal/chwriter/chwriter.go`) |
| `go.opentelemetry.io/collector/pdata` | v1.73.0 | OTLP logs encode and decode (`internal/otlp/otlp.go`) |
| `google.golang.org/grpc` | v1.85.0 | OTLP export from the load generator (`cmd/genbuild/main.go`) |

**Infrastructure:**

| Package | Version | Purpose |
|---------|---------|---------|
| `github.com/prometheus/client_golang` | v1.25.0 | Ingester metrics (`internal/metrics/metrics.go`) |
| `github.com/twmb/franz-go/pkg/kfake` | v0.0.0-20261227173702-17d82d8f1ff0 | Test-only broker |
| `github.com/google/uuid` | v1.6.0 | UUID handling |

**Pinned platform components:**

| Component | Version | Declared in |
|-----------|---------|-------------|
| Apache Kafka (KRaft) | 4.4.0 | `charts/kafka/values.yaml`, `deploy/compose/compose.yaml` |
| ClickHouse server | 26.12.10.4 | `charts/clickhouse-app/values.yaml`, `deploy/compose/compose.yaml` |
| OTel Collector contrib | 0.167.0 | `charts/collector/values.yaml`, `deploy/compose/compose.yaml` |
| Strimzi operator chart | 1.4.0 | `deploy/argocd/apps/strimzi-operator.yaml`, `Makefile` |
| Altinity ClickHouse operator chart | 0.28.1 | `deploy/argocd/apps/clickhouse-operator.yaml`, `Makefile` |
| kube-prometheus-stack chart | 96.11.1 | `deploy/argocd/apps/monitoring.yaml`, `Makefile` |
| argo-cd chart | 10.20.14 | `terraform/envs/kind/main.tf` |
| argocd-apps chart | 2.0.10 | `terraform/envs/kind/main.tf` |
| Terraform provider `tehcyx/kind` | 0.13.0 (`~> 0.9`) | `terraform/envs/kind/.terraform.lock.hcl` |
| Terraform provider `hashicorp/helm` | 2.17.0 (`~> 2.17`) | `terraform/envs/kind/.terraform.lock.hcl` |

Operator chart versions are declared twice (Argo CD apps and `Makefile` target `kind-install`). Change both together. Image versions are declared in both chart values and Compose; keep them equal.

## Configuration

**Environment variables** (read in `cmd/ingester/main.go` and `cmd/replay/main.go`, with local defaults):

| Variable | Default | Used by |
|----------|---------|---------|
| `CLICKHOUSE_ADDR` | `localhost:19000` | ingester, replay, integration tests |
| `CLICKHOUSE_DATABASE` | `telemetry` | ingester, replay |
| `CLICKHOUSE_USER` | `gbj` | ingester, replay |
| `CLICKHOUSE_PASSWORD` | none | ingester, replay |
| `KAFKA_BROKERS` | `localhost:19092` (comma separated) | ingester, replay, Kubernetes Collector config |
| `KAFKA_DLQ_TOPIC` | `cache.events.dlq` | ingester, replay |
| `KAFKA_TOPIC` | `cache.events.v1` | ingester |
| `KAFKA_GROUP` | `ingester` | ingester |
| `METRICS_ADDR` | `:9090` | ingester |

- Read variables with the local `env(key, fallback)` closure (`cmp.Or(os.Getenv(key), fallback)`).
- No `.env` files are used.
- Flush policy (20,000 events or 5 s) and sample rate (20) are constants in `cmd/ingester/main.go`. The sample rate is repeated in `cmd/replay/main.go`; the two must match.

**Command flags:**
- `cmd/genbuild/main.go`: `-target`, `-rate`, `-duration`, `-seed`
- `cmd/replay/main.go`: `-apply`, `-skip-rejected` (dry run unless `-apply`)

**Build and deploy configuration:**
- `Dockerfile`, `.dockerignore` (allow list: `go.mod`, `go.sum`, `cmd`, `internal`)
- `Makefile`
- `charts/*/values.yaml`
- `deploy/env/kind/values-monitoring.yaml`
- Collector config exists in two places: `charts/collector/files/config.yaml` (health check, self metrics, brokers from env) and `deploy/compose/collector.yaml` (neither). Pipeline changes go in both.

## Platform Requirements

**Development:**
- Go 1.27 and Docker (`DEVELOPMENT.md`)
- For Kubernetes: kind, Terraform, Helm, kubectl, about 8 GB for Docker and 10 GB free disk
- Local ports on 127.0.0.1: 19092 (Kafka), 19000 and 18123 (ClickHouse), 14317 (OTLP), 13000 (Grafana port-forward)

**Production:**
- Only a local kind cluster is defined. A cloud environment is not built (`terraform/envs/cloud/README.md`).
- One image `gbj:dev` contains `ingester`, `genbuild` and `replay`; the default entrypoint is `ingester`. It is loaded into kind by `make kind-load`, not pushed to a registry.

## Planned but Absent

`docs/stack.md` lists these; do not assume they exist:
- CI (GitHub Actions) - no `.github/` directory
- `testcontainers-go` - not in `go.mod`; integration tests use the Compose ClickHouse
- KEDA autoscaling

---

*Stack analysis: 2026-12-28*

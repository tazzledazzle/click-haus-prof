---
last_mapped_commit: 12dbfd1
---
# Codebase Structure

**Analysis Date:** 2026-12-28

## Directory Layout

```
click-haus-prof/                      # Repository root
├── .planning/codebase/               # Codebase map documents
└── telemetry-ingestion-pipeline/     # The whole project (one Go module)
    ├── cmd/
    │   ├── genbuild/                 # Load generator binary
    │   ├── ingester/                 # Kafka to ClickHouse service
    │   └── replay/                   # Dead-letter replay tool
    ├── internal/
    │   ├── chwriter/                 # ClickHouse inserts, error classification
    │   ├── consume/                  # Kafka consumer, rebalance, DLQ
    │   ├── counters/                 # Hourly aggregation
    │   ├── event/                    # Event contract
    │   ├── flush/                    # Batching and commit protocol
    │   ├── gen/                      # Synthetic events and scheduler
    │   ├── metrics/                  # Ingester Prometheus metrics
    │   ├── otlp/                     # OTLP logs codec
    │   ├── replay/                   # Dead-letter replay logic
    │   ├── sample/                   # Deterministic sampling
    │   └── validate/                 # Event validation
    ├── charts/                       # One Helm chart per component
    │   ├── clickhouse-app/           # ClickHouse installation, migrations/
    │   ├── collector/                # OTel Collector, files/config.yaml
    │   ├── dashboards/               # Grafana dashboards, files/*.json
    │   ├── genbuild/                 # Load-run Job
    │   ├── ingester/                 # Deployment, replay Job, files/alerts.yaml
    │   └── kafka/                    # Strimzi cluster and topics
    ├── deploy/
    │   ├── argocd/                   # root-app.yaml and apps/
    │   ├── compose/                  # Local Docker Compose stack
    │   └── env/kind/                 # Per-environment Helm values
    ├── terraform/envs/
    │   ├── kind/                     # Cluster and Argo CD
    │   └── cloud/                    # Placeholder README only
    ├── docs/                         # design, stack, pitfalls, open questions
    ├── runbooks/                     # alerts.md
    ├── bin/                          # Built binaries (ignored)
    ├── Dockerfile                    # One image with all three binaries
    ├── Makefile                      # Test, local stack and kind targets
    ├── DEVELOPMENT.md                # How to run it
    ├── README.md                     # Project brief
    ├── go.mod
    └── go.sum
```

## Directory Purposes

**`cmd/`:**
- Purpose: Binaries; flags, environment and wiring only
- Contains: One `main.go` per subdirectory, no tests
- Key files: `cmd/ingester/main.go`

**`internal/`:**
- Purpose: All application logic
- Contains: One package per directory with co-located `_test.go` files
- Key files: `internal/flush/flusher.go`, `internal/flush/batcher.go`, `internal/consume/consumer.go`

**`charts/`:**
- Purpose: Everything deployed to Kubernetes
- Contains: `Chart.yaml`, `templates/`, optional `values.yaml`, `files/`, `migrations/`
- Key files: `charts/clickhouse-app/migrations/0001_init.sql`, `charts/ingester/files/alerts.yaml`

**`deploy/`:**
- Purpose: How charts and local services are run
- Contains: Argo CD Applications, Compose stack, environment values
- Key files: `deploy/argocd/root-app.yaml`, `deploy/compose/compose.yaml`

**`terraform/`:**
- Purpose: Cluster creation and Argo CD bootstrap; Argo CD owns the rest
- Key files: `terraform/envs/kind/main.tf`

**`docs/`:**
- Purpose: Design decisions and risks
- Key files: `docs/design.md`, `docs/pitfalls.md`, `docs/open-questions.md`, `docs/stack.md`
- Note: These include intent that is not built. `docs/design.md` lists an `internal/decode` package (decoding lives in `internal/otlp`), and `docs/stack.md` names CI and testcontainers, neither of which exists. Trust the code.

## Key File Locations

**Entry Points:**
- `cmd/genbuild/main.go`: load generator
- `cmd/ingester/main.go`: ingester service
- `cmd/replay/main.go`: dead-letter replay
- `deploy/argocd/root-app.yaml`: GitOps root

**Configuration:**
- `go.mod`: Go version and dependencies
- `Makefile`: all developer commands
- `Dockerfile`, `.dockerignore`: image build
- `.gitignore`: ignores `bin/` and Terraform state, providers and kubeconfig
- `deploy/compose/collector.yaml`: Collector config for Compose
- `charts/collector/files/config.yaml`: Collector config for Kubernetes
- `deploy/env/kind/values-monitoring.yaml`: kube-prometheus-stack values and the Grafana ClickHouse datasource
- `charts/*/values.yaml`: per-chart settings

**Core Logic:**
- `internal/flush/`: batch boundaries and the protocol
- `internal/consume/consumer.go`: partition workers and backpressure
- `internal/chwriter/`: inserts and rejection rules
- `internal/event/event.go`: event contract

**Testing:**
- `internal/<pkg>/<file>_test.go`: unit tests (Kafka behaviour uses the in-memory `kfake` broker)
- `internal/chwriter/chwriter_integration_test.go`: build tag `integration`, needs ClickHouse
- `internal/metrics/usage_test.go`: checks dashboards and alerts against metric names

## Naming Conventions

**Files:**
- Go: short lowercase, named for the package or the main concept: `consumer.go`, `batcher.go`, `flusher.go`
- Tests: `<file>_test.go`; integration tests `<pkg>_integration_test.go` with `//go:build integration`
- Migrations: `NNNN_description.sql`: `0001_init.sql`
- Argo CD apps: `deploy/argocd/apps/<app-name>.yaml`
- Dashboards: kebab-case JSON: `pipeline-health.json`
- Top-level docs: uppercase (`README.md`, `DEVELOPMENT.md`); under `docs/`, kebab-case

**Directories:**
- Go packages: single lowercase word (`chwriter`, `validate`)
- Charts: kebab-case, matching the Argo CD app name

**Identifiers:**
- Metrics: `gbj_` prefix; alerts: `Gbj` prefix; recording rules: `gbj:`
- Kafka topics: versioned dot names (`cache.events.v1`), plus `cache.events.dlq`
- Runbook anchors: the lowercased alert name

## Where to Add New Code

**New event field:**
1. `internal/event/event.go`
2. `internal/otlp/otlp.go` (key constant, `Logs`, `Decode`) and `internal/otlp/otlp_test.go`
3. `internal/gen/gen.go`
4. A new migration in `charts/clickhouse-app/migrations/`
5. Column list and row values in `internal/chwriter/chwriter.go`
6. `internal/validate/validate.go` if it is constrained
7. `docs/design.md` section 4. Changes are additive; a breaking change gets a new topic.

**New migration:**
- Add `charts/clickhouse-app/migrations/0002_<description>.sql`. Make every statement safe to repeat, because the Job reruns on each upgrade.
- Helm globs `migrations/*.sql` automatically.
- `deploy/compose/compose.yaml` and `internal/chwriter/chwriter_integration_test.go` name `0001_init.sql` explicitly, so update both.
- The integration test splits the file on `;`, so keep semicolons out of comments and string literals.
- Set `non_replicated_deduplication_window` on every insert target.

**New validation rule:**
- `internal/validate/validate.go` with a short fixed reason; test in `internal/validate/validate_test.go`.

**New inserted table:**
- Extend `flush.Store` and the table name constants (`internal/flush/flusher.go`, `internal/flush/prepare.go`), implement in `internal/chwriter/chwriter.go`, add the step in both `Flusher.insert` and `internal/replay/replay.go`, and update the test fakes.

**New ingester metric:**
- `internal/metrics/metrics.go` (field, registration, update in `Flushed` or `Failed`). Pass new data through `flush.Stats`. Then add panels in `charts/dashboards/files/`.

**New alert:**
- Rule in `charts/ingester/files/alerts.yaml` and a matching section in `runbooks/alerts.md`. A new `otelcol_*` metric name must be added to `collectorMetrics` in `internal/metrics/usage_test.go`.

**New dashboard:**
- Drop JSON into `charts/dashboards/files/`; the template picks it up.

**New binary:**
- `cmd/<name>/main.go`. The `Dockerfile` builds `./cmd/...` automatically. Add a Job or Deployment to a chart.

**New deployable component:**
- Chart in `charts/<name>/`, Application in `deploy/argocd/apps/<name>.yaml` with a sync wave, a `helm` line in the `kind-install` target of `Makefile`, and a service in `deploy/compose/compose.yaml` if it is needed locally.

**Collector configuration change:**
- Edit both `charts/collector/files/config.yaml` and `deploy/compose/collector.yaml`.

**New Go package or shared helper:**
- `internal/<name>/`. Put deterministic event logic in its own small package like `internal/sample`. There is no `util` or `pkg` directory.

**New source directory outside `cmd/` and `internal/`:**
- Add it to both the `.dockerignore` allow list and the `Dockerfile` `COPY` lines, or the image build will not see it.

## Special Directories

**`bin/`:**
- Purpose: Locally built binaries
- Generated: Yes
- Committed: No

**`terraform/envs/kind/`:**
- Purpose: Terraform module; `.terraform/`, `*.tfstate*` and `kubeconfig` appear here and hold credentials
- Generated: Partly
- Committed: Only `main.tf` and `.terraform.lock.hcl`

**`terraform/envs/cloud/`:**
- Purpose: Reserved for a cloud environment
- Generated: No
- Committed: Yes

**`.planning/`:**
- Purpose: Planning and codebase map documents, at the repository root
- Generated: Yes
- Committed: Not yet

---

*Structure analysis: 2026-12-28*

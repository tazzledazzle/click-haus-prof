---
last_mapped_commit: 12dbfd1
---

# Coding Conventions

**Analysis Date:** 2026-12-28

All paths are relative to `telemetry-ingestion-pipeline/`. The Go module is `github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline` (`go.mod`, Go 1.27.5). The working tree, including uncommitted changes, is what is described.

## Naming Patterns

**Files:**
- Lowercase, one word per file, named for its main concept: `internal/flush/batcher.go`, `internal/flush/flusher.go`, `internal/flush/prepare.go`, `internal/chwriter/classify.go`.
- A single-concept package has one file named like the package: `internal/otlp/otlp.go`, `internal/sample/sample.go`, `internal/event/event.go`.
- Infrastructure adapters are split from logic: `internal/replay/replay.go` (logic) and `internal/replay/kafka.go` (Kafka source).
- Tests are `<file>_test.go`; build-tagged ones are `<file>_integration_test.go`.

**Packages:**
- Short, lowercase, no underscores, under `internal/`: `flush`, `consume`, `chwriter`, `otlp`, `validate`, `sample`, `counters`, `gen`, `replay`, `metrics`, `event`.
- Names avoid stutter: `flush.Policy`, `gen.Stage`, `replay.Source`, `chwriter.Writer`.

**Functions:**
- Constructors are `New` when the package has one main type (`consume.New`, `gen.New`, `metrics.New`), `NewX` otherwise (`flush.NewBatcher`, `replay.NewKafkaSource`). Connections that dial use `Open` (`chwriter.Open`).
- Pure decision functions are named for what they return: `validate.Reason`, `sample.Decide`, `counters.Aggregate`, `gen.Due`.
- Callbacks are `OnX` fields: `OnError`, `OnReject`, `OnFlush` (`internal/flush/flusher.go`).

**Variables:**
- Short names in small scopes: `b` batch, `r` record or row, `e` event, `w` writer or worker, `c` consumer, `tp` topic-partition, `cl` Kafka client.
- Receivers are one letter, consistent per type: `(f *Flusher)`, `(c *Consumer)`, `(b *Batcher)`.

**Types:**
- Exported `PascalCase`, unexported `camelCase`. Initialisms stay capitalized: `DLQ`, `TP`, `TS`, `InvocationID`, `LatencyMS`.
- Small consumer-side interfaces: `Committer`, `Store`, `DLQ` (`internal/flush/flusher.go`), `Source` (`internal/replay/replay.go`), `Observer` (`internal/consume/consumer.go`).

**Constants:**
- `camelCase` unexported, `PascalCase` exported, grouped by prefix: `keyTenant` (`internal/otlp/otlp.go`), `codeTooManyParts` (`internal/chwriter/classify.go`), `OutcomeHit` (`internal/event/event.go`), `TableRows` (`internal/flush/prepare.go`).
- Use constants from `internal/event` for outcome and method values.

**External names:**
- Prometheus metrics use the `gbj_` prefix with `_total`, `_seconds` or a unit suffix (`internal/metrics/metrics.go`).
- Alerts are `Gbj<PascalCase>` with a matching heading in `runbooks/alerts.md`.
- Env vars are `UPPER_SNAKE`, prefixed by system: `KAFKA_*`, `CLICKHOUSE_*`, `METRICS_ADDR`.
- Flags are kebab-case: `-skip-rejected` (`cmd/replay/main.go`).
- Kafka topics are dotted: `cache.events.v1`, `cache.events.dlq`.
- SQL tables and columns are `snake_case` (`charts/clickhouse-app/migrations/0001_init.sql`).

## Code Style

**Formatting:**
- `gofmt` defaults; `gofmt -l .` reports nothing. There is no `.editorconfig` or formatter config.
- Long composite literals pack several related fields per line rather than one per line (`internal/otlp/otlp.go`, `internal/consume/consumer.go`). Keep this style where gofmt allows it.

**Linting:**
- `go vet ./...` is clean.
- No `.golangci.*` config, lint target or CI exists. `golangci-lint run ./...` with default linters reports 4 findings: unchecked `Close` in `cmd/genbuild/main.go` and `internal/chwriter/chwriter.go`, an ignored `<-done` error in `internal/consume/consumer_test.go`, and `t.Fatal(fmt.Sprintf(...))` in `internal/flush/flusher_test.go`. Do not add more.

**Modern Go idioms (use them):**
- `cmp.Or` for env fallbacks and multi-key sorts (`cmd/ingester/main.go`, `internal/counters/counters.go`)
- `for i := range n`, built-in `min`/`max`
- `slices.SortFunc`, `slices.Contains`, `strings.CutPrefix`, `strings.SplitSeq`
- `math/rand/v2`, `log/slog`, `wg.Go` (`internal/gen/run.go`), `sync.OnceFunc`
- Method and path patterns in `http.ServeMux` (`"GET /metrics"`)

## Import Organization

**Order (blank line between groups):**
1. Standard library
2. Third-party modules
3. This module's `internal/...` packages

```go
import (
	"context"
	"fmt"

	"github.com/ClickHouse/clickhouse-go/v2"

	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/flush"
)
```

**Path Aliases:** None.

## Error Handling

**Wrap with a short lowercase context and `%w`:**
```go
if err := f.Committer.Commit(ctx, b.TP, b.First, IntentMetadata(b.End)); err != nil {
	return fmt.Errorf("save intent: %w", err)
}
```
Name the operation ("open clickhouse", "publish to dlq", "insert rows"), not "failed to". Return the bare error where the caller already adds context (`Writer.insert` in `internal/chwriter/chwriter.go`).

**Classification uses a sentinel plus a wrapper** (`internal/flush/flusher.go`):
```go
var ErrRejected = errors.New("batch rejected")

func Rejected(err error) error { return fmt.Errorf("%w: %w", ErrRejected, err) }
```
Test with `errors.Is` / `errors.As`, never by comparing strings. The one message check is for a ClickHouse code shared by two conditions (`internal/chwriter/classify.go`).

**Rejection is an allow list.** Only errors caused by the rows themselves become `ErrRejected`. Unknown errors stay retryable: a stalled partition loses nothing, a wrong rejection drains the topic into the DLQ. Add new codes to `classify` with a test case in `internal/chwriter/classify_test.go`.

**Retry** lives in one place, `Flusher.FlushWithRetry`: same batch, jittered exponential delay capped at 30 s, ends only on success or context cancel. Do not add retry loops in stores or callers.

**Programs** use `main` calling `run() error`, then `slog.Error` and `os.Exit(1)` (`cmd/ingester/main.go`, `cmd/replay/main.go`). `cmd/genbuild/main.go` handles errors inline; follow the `run()` form for new commands.

**Panic** only for impossible cases, with a comment saying why (`internal/gen/gen.go`).

**Data errors are values, not errors:** `validate.Reason` returns a fixed string that doubles as a metric label. Keep that set small. Invalid events go to the dead-letter table, undecodable records to the DLQ topic.

**Fail loudly on unexpected state:** `flush.ParseIntent` errors on unrecognized commit metadata instead of guessing.

## Logging

**Framework:** `log/slog` with the default handler.

**Patterns:**
- Lowercase message plus key-value pairs, error under `"err"`: `slog.Error("fetch failed", "topic", t, "partition", p, "err", err)`.
- Library packages report through injected callbacks: `internal/flush` never logs, and `internal/consume` wires `OnError` and `OnReject` to `slog` and metrics. `internal/replay` uses a `Report func(string)` field.
- CLI result summaries go to stdout with `fmt.Printf` (`cmd/replay/main.go`, `cmd/genbuild/main.go`).
- Every drop, retry and rejection also has a metric.

## Comments

**When to Comment:**
- Explain why, or the invariant at risk, not what the line does:
```go
// Reported only after the commit, so retries are not counted twice.
// Rebalance callbacks never run while records are being dispatched.
```
- State concurrency guarantees: `// Generator is not safe for concurrent use.`, `mu sync.Mutex // guards workers and offsets`.
- Note where a fact was verified (`internal/metrics/usage_test.go`, `internal/chwriter/chwriter_integration_test.go`).

**Doc comments:**
- Every package has a `// Package x ...` or `// Command x ...` comment.
- Exported identifiers with non-obvious behavior get a Go doc comment starting with the name; self-evident ones (`Config`, `Policy`, `Row` keys) often have none.
- Field meaning and nil or zero semantics go in trailing comments: `QueueMS *uint32 // nil when not reported`.

**TODO markers:** None in use. Unbuilt work is listed under "Not built yet" in `DEVELOPMENT.md`.

## Function Design

**Size:** Small, mostly under 60 lines. Extract unexported helpers (`take`, `replay` in `internal/flush/batcher.go`; `insert`, `reject`, `publish` in `internal/flush/flusher.go`). The largest non-test file is `internal/consume/consumer.go` (323 lines).

**Parameters:**
- `context.Context` first for anything doing I/O.
- Config structs when there are many settings (`consume.Config`, `chwriter.Options`); exported-field structs for dependency injection (`flush.Flusher`, `replay.Replayer`).
- Optional fields are marked `// optional` and nil-checked at the call site.
- Time is passed in for determinism: `Batcher.Next(now)`, `Generator.Invocation(n, now)`.

**Return Values:**
- `(value, bool)` for "maybe present" (`Batcher.Next`), `(item, ok, error)` for iterators (`Source.Next`).
- Named results only when two meanings need labeling: `(rejected bool, err error)`, `(rate uint16, keep bool)`.

**Determinism:** Anything on the replay path must depend only on its input, so ingest and replay produce identical inserts. See the sorted output of `counters.Aggregate`, the hash-based `sample.Decide` and `Prepared.Add`.

**Concurrency:** One goroutine per partition; `sync.Mutex` for shared maps and buffers; non-blocking send on a 1-buffered `notify` channel; `done` channels for shutdown (`internal/consume/consumer.go`).

## Module Design

**Exports:** Export only what another package or `cmd/` uses. Pure logic packages expose one or two functions. State interface conformance in a comment: `// Writer implements flush.Store.`

**Dependency direction:** `event` is the leaf contract. `flush` depends on `counters`, `validate`, `sample` and defines the interfaces that `chwriter` and `consume` implement. Keep Kafka and ClickHouse client imports out of `flush`. Only `cmd/` wires concrete types together.

**Barrel Files:** Not applicable.

**Configuration:** Env vars with local-development defaults, read only in `cmd/` through the local `env(key, fallback)` closure. Passwords have no fallback in code. Tuning values (batch policy, sample rate) are literals in `cmd/ingester/main.go`; `SampleRate` is repeated in `cmd/replay/main.go` and the two must match.

## Non-Go Conventions

**Helm (`charts/`):**
- One chart per component; alerts and dashboards as plain files under `files/`, pulled in with `.Files.Get` / `.Files.Glob`.
- Shared snippets in `charts/ingester/templates/_helpers.tpl` (`gbj.env`, `gbj.securityContext`).
- Flow-style YAML for short maps; comments explain non-obvious choices.
- Pods: read-only root filesystem, non-root, all capabilities dropped, secrets through `secretKeyRef`, NetworkPolicy for the ingester and replay.

**Argo CD (`deploy/argocd/apps/`):** One `Application` per chart, ordered by `argocd.argoproj.io/sync-wave`, same `syncPolicy` block in each.

**Versions:** Pin images, chart versions and tools (`deploy/compose/compose.yaml`, `Makefile`).

**Makefile:** Lowercase kebab targets listed in `.PHONY`, `##` description where useful.

**Docs:** `DEVELOPMENT.md` (commands, layout), `docs/design.md`, `docs/pitfalls.md` (failure, guard, proof), `runbooks/alerts.md` (one section per alert).

**Project skills:** No `.claude/skills/` or `.agents/skills/` directory and no `CLAUDE.md`.

---

*Convention analysis: 2026-12-28*

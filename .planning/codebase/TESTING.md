---
last_mapped_commit: 12dbfd1
---

# Testing Patterns

**Analysis Date:** 2026-12-28

All paths are relative to `telemetry-ingestion-pipeline/`.

## Test Framework

**Runner:**
- Go standard `testing` package (Go 1.27.5)
- Config: none; targets are in `Makefile`

**Assertion Library:**
- None. Plain `if` with `t.Fatalf` / `t.Errorf`; `slices.Equal`, `maps.Equal`, `reflect.DeepEqual`, `errors.Is`. Do not add testify.

**Run Commands:**
```bash
make test                      # go test -race ./...
make up && make integration    # adds -tags integration against ClickHouse on localhost:19000
go test -cover ./...           # coverage
go test -run TestName ./internal/flush
```
There is no watch mode and no CI. Tests run only when invoked locally.

## Test File Organization

**Location:** Next to the code, in the same package (white-box). Tests reach unexported items such as `classify` and `Writer.conn`.

**Naming:**
- `<file>_test.go`; `chwriter_integration_test.go` starts with `//go:build integration`.
- Test names are sentences about behavior: `TestNothingIsInsertedIfIntentCannotBeSaved`, `TestStalledReceiverDropsInsteadOfSlowingTheSchedule`. Short names such as `TestReason` and `TestToken` are for single-function tables.

**Structure:**
```
internal/
  flush/     flusher_test.go  batcher_test.go        # fakes for commit, store, DLQ
  consume/   consumer_test.go                        # in-memory Kafka (kfake)
  replay/    replay_test.go   kafka_test.go
  chwriter/  classify_test.go chwriter_integration_test.go
  metrics/   metrics_test.go  usage_test.go          # usage_test checks chart files
  gen/       gen_test.go      run_test.go
  otlp/ validate/ sample/ counters/                  # one pure-logic test file each
```
`internal/event` (types only) and `cmd/*` have no tests.

## Test Structure

**Table-driven with subtests** (`internal/validate/validate_test.go`):
```go
tests := []struct {
	name   string
	mutate func(*event.Event)
	want   string
}{
	{"valid", func(*event.Event) {}, ""},
	{"bad uuid", func(e *event.Event) { e.InvocationID = "nope" }, "bad_invocation_id"},
}
for _, tt := range tests {
	t.Run(tt.name, func(t *testing.T) {
		e := valid()
		tt.mutate(&e)
		if got := Reason(e); got != tt.want {
			t.Fatalf("Reason() = %q, want %q", got, tt.want)
		}
	})
}
```
Map-keyed tables are used for small cases (`internal/otlp/otlp_test.go`, `internal/flush/flusher_test.go`).

**Scenario tests** read as arrange, act, assert with no section labels, one behavior per function.

**Patterns:**
- Setup: helper functions that call `t.Helper()` (`cluster`, `produce`, `start`, `committed` in `internal/consume/consumer_test.go`).
- Teardown: `t.Cleanup` inside helpers, `defer` in test bodies.
- Assertion messages show actual values, then expected: `t.Fatalf("counted=%d rows=%d, want 15/15", c, r)`.
- Comments explain why the scenario matters.
- `t.Parallel()` is not used.

## Mocking

**Framework:** None. Hand-written fakes that implement the production interfaces.

**Recording fake with failure injection** (`internal/flush/flusher_test.go`):
```go
type fake struct {
	calls    []string
	seen     map[string]bool // token dedup, like ClickHouse
	rejectOn string          // the call whose data is refused
	failOn   string          // the call that fails
	// plus stored offset, metadata, rows, dead letters, DLQ records
}

func (f *fake) call(name string) error {
	f.calls = append(f.calls, name)
	if name == f.failOn {
		return errors.New("boom")
	}
	if name == f.rejectOn {
		return Rejected(errors.New("bad data"))
	}
	return nil
}
```
`internal/consume/consumer_test.go` has a mutex-guarded `store` (with `failRows`, `reject`) and a `recorder` Observer. `internal/replay/replay_test.go` has `source` and `store` fakes. Fakes are local to each test package.

**Kafka** is not faked by hand: use `kfake` from franz-go, a real in-memory broker.
```go
c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, topic, dlq))
if err != nil {
	t.Fatal(err)
}
t.Cleanup(c.Close)
```

**HTTP** uses `httptest.NewRecorder` against the handler (`internal/metrics/metrics_test.go`).

**What to Mock:**
- `flush.Store`, `flush.Committer`, `flush.DLQ`, `replay.Source`, `consume.Observer`, `gen.Send`.
- The decoder: `consume` and `replay` tests inject a JSON `Decoder` in place of `otlp.Decode`.
- A store fake must deduplicate by token when the test checks counts.

**What NOT to Mock:**
- Kafka protocol behavior (commit metadata, rebalance, headers): use `kfake`.
- ClickHouse behavior (dedup tokens, error codes, materialized views): use the integration test against a real server.
- Pure packages (`validate`, `sample`, `counters`, `otlp`): call them directly.

## Fixtures and Factories

**Test Data** is built in code (`internal/flush/batcher_test.go`):
```go
var (
	tp = TopicPartition{Topic: "cache.events.v1", Partition: 3}
	t0 = time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)
)

// rec builds a record holding n valid miss events.
func rec(offset int64, n int) Record { ... }

var policy = Policy{MaxEvents: 10, MaxWait: 5 * time.Second}
```
Other factories: `valid()` (validate), `events(n)` (consume), `item(source, bad, inserted...)` (replay), `newFake()`, `flusher(f)`, `batch(records...)`.

**Determinism:** fixed timestamps and a fixed invocation UUID; `gen.New(seed)` for generated data. Time-dependent logic takes `now` as a parameter.

**Location:** In the test files. There is no `testdata/` directory. The integration test and Compose share the real schema, `charts/clickhouse-app/migrations/0001_init.sql`.

## Coverage

**Requirements:** None enforced.

**Measured** with `go test -cover ./...` (unit tests only, without `-race` or the integration tag):

| Package | Coverage |
|---------|----------|
| `internal/counters`, `internal/metrics`, `internal/sample`, `internal/validate` | 100% |
| `internal/flush` | 97.7% |
| `internal/gen` | 97.0% |
| `internal/otlp` | 96.4% |
| `internal/replay` | 89.3% |
| `internal/consume` | 88.7% |
| `internal/chwriter` | 17.1% (inserts are covered only by the integration test) |
| `cmd/genbuild`, `cmd/ingester`, `cmd/replay` | 0% |

All unit tests pass in that run.

**View Coverage:**
```bash
go test -coverprofile=cover.out ./... && go tool cover -html=cover.out
```

## Test Types

**Unit Tests:** Pure logic and the flush protocol against fakes.

**Broker-level Tests** (no Docker, part of `make test`): `internal/consume/consumer_test.go` and `internal/replay/kafka_test.go` run against `kfake`.

**Integration Tests** (`internal/chwriter/chwriter_integration_test.go`):
- Require `CLICKHOUSE_ADDR` and the Compose ClickHouse; the test fails rather than skips without it.
- `setup(t)` creates a uniquely named `gbj_test_*` database and applies the migration by splitting on `;`, so migrations must not contain `;` inside a statement or comment.
- Databases are not dropped, so they accumulate.
- Credentials are the throwaway local values from `deploy/compose/compose.yaml`.
- Cover token deduplication and real server rejection codes.

**Config Contract Tests** (`internal/metrics/usage_test.go`):
- Every `gbj_*` name in `charts/dashboards/files/*.json` and `charts/ingester/files/alerts.yaml` must be exported by `metrics.New()`.
- Every `otelcol_*` name in those files must be in the `collectorMetrics` allow list, verified against Collector 0.167.0. Update the list when the Collector version or config changes.
- A new metric with labels must be pre-initialized in `metrics.New()`, or it is absent from the scrape and the first test fails when a chart references it.
- Metrics from other exporters (such as `kafka_consumergroup_lag`) are not checked.

**Helm, Terraform, Compose, Argo CD:** No automated tests.

**E2E Tests:** Not automated. The manual path is `make up`, `make ingester`, `make bench`, `make query`. `docs/pitfalls.md` lists failure drills in its "Test" columns; many have no automated equivalent.

## Common Patterns

**Async Testing:** poll with a deadline, never a bare sleep (`internal/consume/consumer_test.go`):
```go
eventually(t, "the final commit", func() bool {
	at, md := committed(t, cl)
	return at == 3 && md == ""
})
```
`eventually` polls every 20 ms for up to 15 s. Stop consumers with the `sync.OnceFunc` returned by `start`, which is safe to call both explicitly and deferred. Guard fake state with a mutex. Bound blocking fetches with `context.WithTimeout`.

**Error Testing:**
```go
if err := fl.FlushWithRetry(ctx, batch(rec(200, 1))); !errors.Is(err, context.Canceled) {
	t.Fatalf("err = %v, want context.Canceled", err)
}
```
Check both that the error occurred and that state did not advance (offset, metadata, inserts, acks).

**Crash and Replay Testing:** inject a failure at each step, rebuild a new `Batcher` from only the committed offset and metadata, then assert each event is counted once (`TestCrashAtAnyStepThenReplayCountsEachEventOnce`). Extend this loop when adding a step to the flush protocol.

**Timing-sensitive Tests:** `internal/gen/run_test.go` runs on the real clock and asserts exact scheduled totals plus an elapsed bound. Keep such tests short.

---

*Testing analysis: 2026-12-28*

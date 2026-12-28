//go:build integration

package chwriter

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/counters"
	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/event"
	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/flush"
)

// setup applies the schema to a new, uniquely named database.
func setup(t *testing.T) *Writer {
	t.Helper()
	addr := os.Getenv("CLICKHOUSE_ADDR")
	if addr == "" {
		t.Fatal("set CLICKHOUSE_ADDR, or run make integration")
	}
	ctx := context.Background()
	admin, err := Open(ctx, Options{Addr: addr, Username: "gbj", Password: "gbj", Database: "default"})
	if err != nil {
		t.Fatal(err)
	}
	db := fmt.Sprintf("gbj_test_%d", time.Now().UnixNano())
	if err := admin.conn.Exec(ctx, "CREATE DATABASE "+db); err != nil {
		t.Fatal(err)
	}
	w, err := Open(ctx, Options{Addr: addr, Username: "gbj", Password: "gbj", Database: db})
	if err != nil {
		t.Fatal(err)
	}
	schema, err := os.ReadFile("../../charts/clickhouse-app/migrations/0001_init.sql")
	if err != nil {
		t.Fatal(err)
	}
	for stmt := range strings.SplitSeq(string(schema), ";") {
		if strings.TrimSpace(stmt) == "" {
			continue
		}
		if err := w.conn.Exec(ctx, stmt); err != nil {
			t.Fatalf("%v\n%s", err, stmt)
		}
	}
	return w
}

func count(t *testing.T, w *Writer, query string) uint64 {
	t.Helper()
	var n uint64
	if err := w.conn.QueryRow(context.Background(), query).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestRepeatedTokenHasNoEffect(t *testing.T) {
	w, ctx := setup(t), context.Background()
	now := time.Now().UTC().Truncate(time.Millisecond)
	queue := uint32(3)
	e := event.Event{
		TS: now, Tenant: "acme", InvocationID: "3f2b8c1e-9d4a-4f6b-8a2e-1c5d7e9f0a1b", RequestID: 1,
		Mnemonic: "Javac", Method: event.MethodGetActionResult, Outcome: event.OutcomeHit,
		BlobSize: 10, LatencyMS: 5, QueueMS: &queue,
	}
	e2 := e
	e2.RequestID, e2.QueueMS = 2, nil

	cnt := []counters.Row{{Key: counters.Key{Hour: now.Truncate(time.Hour), Tenant: "acme", Mnemonic: "Javac",
		Method: e.Method, Outcome: e.Outcome}, Count: 2, Bytes: 20}}
	rows := []flush.Row{{Event: e, SampleRate: 20}, {Event: e2, SampleRate: 1}}
	dead := []flush.DeadLetter{{Offset: 9, Reason: "bad_outcome", Event: e}}

	for range 3 {
		if err := w.InsertCounters(ctx, "t:0:0:1", cnt); err != nil {
			t.Fatal(err)
		}
		if err := w.InsertRows(ctx, "t:0:0:1", rows); err != nil {
			t.Fatal(err)
		}
		if err := w.InsertDeadLetters(ctx, "t:0:0:1", dead); err != nil {
			t.Fatal(err)
		}
	}

	check := func(what, query string, want uint64) {
		t.Helper()
		if got := count(t, w, query); got != want {
			t.Errorf("%s = %d, want %d", what, got, want)
		}
	}
	check("counted events", "SELECT sum(cnt) FROM action_counters", 2)
	check("detail rows", "SELECT count() FROM action_requests", 2)
	check("dead letters", "SELECT count() FROM dead_letter_events", 1)
	// The materialized view must not receive retried inserts either.
	check("rollup rows", "SELECT count() FROM action_latency_hourly", 1)

	// The token decides, not the content: a replay that lost records to
	// retention must still be dropped.
	other := []counters.Row{cnt[0]}
	other[0].Count = 99
	if err := w.InsertCounters(ctx, "t:0:0:1", other); err != nil {
		t.Fatal(err)
	}
	check("counted events after same token, new data", "SELECT sum(cnt) FROM action_counters", 2)

	// A new token is a new batch.
	if err := w.InsertCounters(ctx, "t:0:2:3", cnt); err != nil {
		t.Fatal(err)
	}
	check("counted events after a new batch", "SELECT sum(cnt) FROM action_counters", 4)
}

// These provoke the errors from a real server, so the codes are not guesses.
func TestRealServerRejections(t *testing.T) {
	w, ctx := setup(t), context.Background()
	row := func(day int) flush.Row {
		return flush.Row{SampleRate: 1, Event: event.Event{
			TS: time.Now().UTC().AddDate(0, 0, day), Tenant: "acme", RequestID: uint64(day) + 1,
			InvocationID: "3f2b8c1e-9d4a-4f6b-8a2e-1c5d7e9f0a1b", Mnemonic: "Javac",
			Method: event.MethodGetActionResult, Outcome: event.OutcomeMiss,
		}}
	}

	spread := make([]flush.Row, 120) // more daily partitions than one block may touch
	for i := range spread {
		spread[i] = row(i)
	}
	if err := w.InsertRows(ctx, "t:0:0:0", spread); !errors.Is(err, flush.ErrRejected) {
		t.Errorf("too many partitions: %v, want a rejection", err)
	}

	if err := w.conn.Exec(ctx, "ALTER TABLE action_requests ADD CONSTRAINT small CHECK latency_ms < 1000"); err != nil {
		t.Fatal(err)
	}
	slow := row(0)
	slow.LatencyMS = 5000
	if err := w.InsertRows(ctx, "t:0:1:1", []flush.Row{slow}); !errors.Is(err, flush.ErrRejected) {
		t.Errorf("constraint violation: %v, want a rejection", err)
	}

	missing, err := Open(ctx, Options{Addr: os.Getenv("CLICKHOUSE_ADDR"), Username: "gbj", Password: "gbj", Database: "default"})
	if err != nil {
		t.Fatal(err)
	}
	// An empty database has no tables: a setup problem that must not be dead-lettered.
	if err := missing.conn.Exec(ctx, "CREATE DATABASE IF NOT EXISTS gbj_empty"); err != nil {
		t.Fatal(err)
	}
	empty, err := Open(ctx, Options{Addr: os.Getenv("CLICKHOUSE_ADDR"), Username: "gbj", Password: "gbj", Database: "gbj_empty"})
	if err != nil {
		t.Fatal(err)
	}
	if err := empty.InsertRows(ctx, "t:0:2:2", []flush.Row{row(0)}); err == nil || errors.Is(err, flush.ErrRejected) {
		t.Errorf("missing table: %v, want a retryable error", err)
	}
}

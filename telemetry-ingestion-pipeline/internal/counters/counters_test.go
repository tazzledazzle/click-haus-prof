package counters

import (
	"reflect"
	"testing"
	"time"

	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/event"
)

func TestAggregateGroupsByHourAndDimensions(t *testing.T) {
	at := func(h, m int) time.Time { return time.Date(2026, 1, 1, h, m, 0, 0, time.UTC) }
	base := event.Event{Tenant: "t", Repo: "r", Mnemonic: "Javac", Method: event.MethodGetActionResult, Outcome: event.OutcomeHit}
	with := func(ts time.Time, size uint64, outcome string) event.Event {
		e := base
		e.TS, e.BlobSize, e.Outcome = ts, size, outcome
		return e
	}

	got := Aggregate([]event.Event{
		with(at(10, 5), 100, event.OutcomeHit),
		with(at(11, 0), 1, event.OutcomeHit),
		with(at(10, 59), 50, event.OutcomeHit),
		with(at(10, 1), 7, event.OutcomeMiss),
	})

	row := func(h int, outcome string, cnt, bytes uint64) Row {
		return Row{Key: Key{Hour: at(h, 0), Tenant: "t", Repo: "r", Mnemonic: "Javac",
			Method: event.MethodGetActionResult, Outcome: outcome}, Count: cnt, Bytes: bytes}
	}
	// Order is deterministic so that a replayed batch produces an identical insert.
	want := []Row{
		row(10, event.OutcomeHit, 2, 150),
		row(10, event.OutcomeMiss, 1, 7),
		row(11, event.OutcomeHit, 1, 1),
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got  %+v\nwant %+v", got, want)
	}
}

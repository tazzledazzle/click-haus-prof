package sample

import (
	"testing"

	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/event"
)

func TestNonHitsAreAlwaysKeptAtRateOne(t *testing.T) {
	for _, o := range []string{event.OutcomeMiss, event.OutcomeExecuted, event.OutcomeError} {
		for id := range uint64(200) {
			rate, keep := Decide(event.Event{InvocationID: "a", RequestID: id, Outcome: o}, 20)
			if !keep || rate != 1 {
				t.Fatalf("%s/%d: keep=%v rate=%d, want true/1", o, id, keep, rate)
			}
		}
	}
}

func TestHitsAreSampledDeterministicallyAtRoughlyOneInN(t *testing.T) {
	const total, n = 100_000, 20
	kept := 0
	for id := range uint64(total) {
		e := event.Event{InvocationID: "inv", RequestID: id, Outcome: event.OutcomeHit}
		rate, keep := Decide(e, n)
		if _, again := Decide(e, n); again != keep {
			t.Fatalf("decision for %d changed between calls", id)
		}
		if keep {
			kept++
			if rate != n {
				t.Fatalf("rate = %d, want %d", rate, n)
			}
		}
	}
	if want := total / n; kept < want*9/10 || kept > want*11/10 {
		t.Fatalf("kept %d hits, want %d within 10%%", kept, want)
	}
}

func TestRateOfOneOrLessKeepsEverything(t *testing.T) {
	for _, n := range []uint16{0, 1} {
		rate, keep := Decide(event.Event{Outcome: event.OutcomeHit}, n)
		if !keep || rate != 1 {
			t.Fatalf("n=%d: keep=%v rate=%d, want true/1", n, keep, rate)
		}
	}
}

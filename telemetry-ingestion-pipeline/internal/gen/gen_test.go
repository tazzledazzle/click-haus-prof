package gen

import (
	"reflect"
	"testing"
	"time"

	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/validate"
)

var now = time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)

func TestSameSeedProducesSameEvents(t *testing.T) {
	a, b := New(42).Invocation(100, now), New(42).Invocation(100, now)
	if !reflect.DeepEqual(a, b) {
		t.Fatal("runs with one seed differ")
	}
	if reflect.DeepEqual(a, New(43).Invocation(100, now)) {
		t.Fatal("different seeds produced the same events")
	}
}

func TestEventsAreValidAndShareOneResource(t *testing.T) {
	g := New(1)
	hits, total := 0, 0
	for range 100 {
		events := g.Invocation(100, now)
		if len(events) != 100 {
			t.Fatalf("got %d events, want 100", len(events))
		}
		for _, e := range events {
			if r := validate.Reason(e); r != "" {
				t.Fatalf("invalid event: %s %+v", r, e)
			}
			if e.Tenant != events[0].Tenant || e.InvocationID != events[0].InvocationID || e.Repo != events[0].Repo {
				t.Fatal("events of one invocation must share a resource")
			}
			total++
			if e.Outcome == "hit" {
				hits++
			}
		}
	}
	if share := float64(hits) / float64(total); share < 0.7 || share > 0.9 {
		t.Fatalf("hit share %.2f, want about 0.8", share)
	}
}

func TestDueFollowsStagesIncludingRamps(t *testing.T) {
	stages := []Stage{
		{Duration: 10 * time.Second, From: 0, To: 100}, // ramp: 500 events
		{Duration: 10 * time.Second, From: 100, To: 100},
	}
	for _, tt := range []struct {
		at   time.Duration
		want int
	}{{0, 0}, {5 * time.Second, 125}, {10 * time.Second, 500}, {15 * time.Second, 1000}, {time.Hour, 1500}} {
		if got := Due(stages, tt.at); got != tt.want {
			t.Errorf("Due(%v) = %d, want %d", tt.at, got, tt.want)
		}
	}
}

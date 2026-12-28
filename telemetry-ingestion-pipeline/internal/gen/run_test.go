package gen

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/event"
)

var short = []Stage{{Duration: 500 * time.Millisecond, From: 2000, To: 2000}} // 1000 events

func TestRunSendsEverythingScheduled(t *testing.T) {
	var received atomic.Int64
	stats := Run(context.Background(), New(1), short, func(_ context.Context, ev []event.Event) error {
		received.Add(int64(len(ev)))
		return nil
	})
	if stats.Sent != 1000 || received.Load() != 1000 || stats.Dropped != 0 || stats.Failed != 0 {
		t.Fatalf("stats=%+v received=%d", stats, received.Load())
	}
}

func TestStalledReceiverDropsInsteadOfSlowingTheSchedule(t *testing.T) {
	big := []Stage{{Duration: 500 * time.Millisecond, From: 100_000, To: 100_000}}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	start := time.Now()
	stats := Run(ctx, New(1), big, func(ctx context.Context, _ []event.Event) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
			return errors.New("slow and failing")
		}
	})
	if stats.Dropped == 0 || stats.Sent != 0 {
		t.Fatalf("stats=%+v, want drops and nothing sent", stats)
	}
	if total := stats.Sent + stats.Dropped + stats.Failed; total != 50_000 {
		t.Fatalf("accounted for %d events, want 50000", total)
	}
	if took := time.Since(start); took > 4*time.Second {
		t.Fatalf("run took %v", took)
	}
}

package gen

import (
	"context"
	"sync"
	"time"

	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/event"
)

const (
	perInvocation = 500
	senders       = 4
	queued        = 64 // invocations waiting for a sender
	tick          = 50 * time.Millisecond
)

// Send delivers one invocation's events.
type Send func(context.Context, []event.Event) error

// Stats accounts for every scheduled event, for reconciliation with the database.
type Stats struct {
	Sent, Dropped, Failed int
	SentByOutcome         map[string]int
}

// Run sends events on the open-loop schedule. A slow receiver causes drops, not
// a slower schedule. Failed sends are not retried, since that could duplicate.
func Run(ctx context.Context, g *Generator, stages []Stage, send Send) Stats {
	var (
		mu    sync.Mutex
		wg    sync.WaitGroup
		stats = Stats{SentByOutcome: map[string]int{}}
		queue = make(chan []event.Event, queued)
		total time.Duration
	)
	for _, s := range stages {
		total += s.Duration
	}
	for range senders {
		wg.Go(func() {
			for events := range queue {
				err := send(ctx, events)
				mu.Lock()
				if err != nil {
					stats.Failed += len(events)
				} else {
					stats.Sent += len(events)
					for _, e := range events {
						stats.SentByOutcome[e.Outcome]++
					}
				}
				mu.Unlock()
			}
		})
	}

	ticker := time.NewTicker(tick)
	defer ticker.Stop()
	start, scheduled, dropped := time.Now(), 0, 0
	for elapsed := time.Duration(0); elapsed < total && ctx.Err() == nil; {
		select {
		case <-ctx.Done():
			continue
		case <-ticker.C:
		}
		elapsed = min(time.Since(start), total)
		for due := Due(stages, elapsed); scheduled < due; {
			events := g.Invocation(min(due-scheduled, perInvocation), time.Now())
			scheduled += len(events)
			select {
			case queue <- events:
			default:
				dropped += len(events)
			}
		}
	}
	close(queue)
	wg.Wait()
	stats.Dropped = dropped
	return stats
}

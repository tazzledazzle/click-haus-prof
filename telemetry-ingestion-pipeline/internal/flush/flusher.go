package flush

import (
	"context"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/counters"
	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/event"
	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/sample"
	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/validate"
)

// Row is a stored detail row.
type Row struct {
	event.Event
	SampleRate uint16
}

// DeadLetter is a decoded event that failed validation.
type DeadLetter struct {
	Offset int64
	Reason string
	Event  event.Event
}

// Committer saves the group offset and its metadata. It must fail if this
// consumer no longer owns the partition.
type Committer interface {
	Commit(ctx context.Context, tp TopicPartition, offset int64, metadata string) error
}

// Store inserts into the database. A repeated token must have no effect.
type Store interface {
	InsertCounters(ctx context.Context, token string, rows []counters.Row) error
	InsertRows(ctx context.Context, token string, rows []Row) error
	InsertDeadLetters(ctx context.Context, token string, rows []DeadLetter) error
}

// DLQ receives records that cannot be decoded.
type DLQ interface {
	Publish(ctx context.Context, tp TopicPartition, offset int64, value []byte) error
}

type Flusher struct {
	Committer  Committer
	Store      Store
	DLQ        DLQ
	SampleRate uint16

	Backoff time.Duration // first retry delay; doubles up to 30 s
	OnError func(error)   // optional, called for every failed attempt
}

// Flush writes one batch: save intent, insert, commit.
func (f *Flusher) Flush(ctx context.Context, b Batch) error {
	if err := f.Committer.Commit(ctx, b.TP, b.First, IntentMetadata(b.End)); err != nil {
		return fmt.Errorf("save intent: %w", err)
	}

	var (
		valid []event.Event
		rows  []Row
		dead  []DeadLetter
	)
	for _, r := range b.Records {
		if r.Undecodable != nil {
			// The DLQ is at-least-once: a replay publishes it again.
			if err := f.DLQ.Publish(ctx, b.TP, r.Offset, r.Undecodable); err != nil {
				return fmt.Errorf("publish to dlq: %w", err)
			}
			continue
		}
		for _, e := range r.Events {
			if e.Tenant == "" {
				e.Tenant = event.UnknownTenant
			}
			if reason := validate.Reason(e); reason != "" {
				dead = append(dead, DeadLetter{Offset: r.Offset, Reason: reason, Event: e})
				continue
			}
			valid = append(valid, e) // counted before sampling
			if rate, keep := sample.Decide(e, f.SampleRate); keep {
				rows = append(rows, Row{Event: e, SampleRate: rate})
			}
		}
	}

	token := b.Token()
	if len(valid) > 0 {
		if err := f.Store.InsertCounters(ctx, token, counters.Aggregate(valid)); err != nil {
			return fmt.Errorf("insert counters: %w", err)
		}
	}
	if len(rows) > 0 {
		if err := f.Store.InsertRows(ctx, token, rows); err != nil {
			return fmt.Errorf("insert rows: %w", err)
		}
	}
	if len(dead) > 0 {
		if err := f.Store.InsertDeadLetters(ctx, token, dead); err != nil {
			return fmt.Errorf("insert dead letters: %w", err)
		}
	}

	if err := f.Committer.Commit(ctx, b.TP, b.End+1, ""); err != nil {
		return fmt.Errorf("commit: %w", err)
	}
	return nil
}

// FlushWithRetry retries the same batch until it succeeds or ctx ends.
func (f *Flusher) FlushWithRetry(ctx context.Context, b Batch) error {
	delay := f.Backoff
	if delay <= 0 {
		delay = 100 * time.Millisecond
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := f.Flush(ctx, b)
		if err == nil {
			return nil
		}
		if f.OnError != nil {
			f.OnError(err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay/2 + rand.N(delay/2+1)): // jitter
		}
		delay = min(delay*2, 30*time.Second)
	}
}

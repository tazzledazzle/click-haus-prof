// Package replay inserts dead-lettered records straight into the database,
// skipping the tables that already hold them.
package replay

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/counters"
	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/event"
	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/flush"
)

// Item is one dead-letter record.
type Item struct {
	Source   string // original topic/partition/offset
	Value    []byte
	Reason   string
	Inserted []string
	position int64 // in the dead-letter topic
	part     int32
}

// Source yields records until the end of the topic, and remembers progress.
type Source interface {
	Next(ctx context.Context) (Item, bool, error)
	Ack(ctx context.Context, it Item) error
}

type Replayer struct {
	Source       Source
	Store        flush.Store
	Decode       func([]byte) ([]event.Event, error)
	SampleRate   uint16
	Apply        bool         // false reports what would happen and changes nothing
	SkipRejected bool         // move past records the database still refuses
	Report       func(string) // optional, one line per record
}

type Summary struct {
	Records, Events, Undecodable, StillRejected int
}

// Run processes records in order and stops at the first one it cannot handle.
func (r *Replayer) Run(ctx context.Context) (Summary, error) {
	var sum Summary
	for {
		it, ok, err := r.Source.Next(ctx)
		if err != nil || !ok {
			return sum, err
		}
		if err := r.one(ctx, it, &sum); err != nil {
			return sum, fmt.Errorf("record from %q: %w", it.Source, err)
		}
	}
}

func (r *Replayer) one(ctx context.Context, it Item, sum *Summary) error {
	if it.Source == "" {
		return errors.New("no source header, so there is no stable token")
	}
	sum.Records++
	events, err := r.Decode(it.Value)
	if err != nil {
		sum.Undecodable++
		r.report("%s: undecodable, cannot be replayed", it.Source)
		return r.ack(ctx, it)
	}
	var p flush.Prepared
	p.Add(it.position, events, r.SampleRate)
	sum.Events += len(p.Valid)
	r.report("%s: %d events, already inserted %v, reason: %s", it.Source, len(p.Valid), it.Inserted, it.Reason)
	if !r.Apply {
		return nil
	}

	// The same origin always gets the same token, so running twice is harmless.
	token := "replay:" + it.Source
	for _, step := range []struct {
		table string
		n     int
		run   func() error
	}{
		{flush.TableCounters, len(p.Valid), func() error { return r.Store.InsertCounters(ctx, token, counters.Aggregate(p.Valid)) }},
		{flush.TableRows, len(p.Rows), func() error { return r.Store.InsertRows(ctx, token, p.Rows) }},
		{flush.TableDeadLetters, len(p.Dead), func() error { return r.Store.InsertDeadLetters(ctx, token, p.Dead) }},
	} {
		if step.n == 0 || slices.Contains(it.Inserted, step.table) {
			continue
		}
		err := step.run()
		if errors.Is(err, flush.ErrRejected) && r.SkipRejected {
			sum.StillRejected++
			r.report("%s: still rejected, skipped: %v", it.Source, err)
			break
		}
		if err != nil {
			return fmt.Errorf("insert %s: %w", step.table, err)
		}
	}
	return r.ack(ctx, it)
}

func (r *Replayer) ack(ctx context.Context, it Item) error {
	if !r.Apply {
		return nil
	}
	return r.Source.Ack(ctx, it)
}

func (r *Replayer) report(format string, args ...any) {
	if r.Report != nil {
		r.Report(fmt.Sprintf(format, args...))
	}
}

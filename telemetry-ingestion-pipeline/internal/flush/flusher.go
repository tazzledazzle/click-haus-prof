package flush

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/counters"
	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/event"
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

// DLQ receives records that will never reach the database.
type DLQ interface {
	Publish(ctx context.Context, r DeadRecord) error
}

// DeadRecord is a Kafka record on its way to the dead-letter topic.
type DeadRecord struct {
	TP       TopicPartition
	Offset   int64
	Value    []byte
	Reason   string
	Token    string
	Inserted []string // tables that already hold this batch
}

// ErrRejected marks an insert that failed because of the batch's own data, so
// retrying cannot help. A Store must not use it for outages or for errors that
// would affect every batch, such as a missing table.
var ErrRejected = errors.New("batch rejected")

// Rejected wraps err so that errors.Is(err, ErrRejected) holds.
func Rejected(err error) error { return fmt.Errorf("%w: %w", ErrRejected, err) }

type Flusher struct {
	Committer  Committer
	Store      Store
	DLQ        DLQ
	SampleRate uint16

	Backoff time.Duration // first retry delay; doubles up to 30 s
	OnError func(error)   // optional, called for every failed attempt

	OnReject func(Batch, error) // optional, called when a batch is dead-lettered
	OnFlush  func(Stats)        // optional, called once per committed batch
}

// Flush writes one batch: save intent, insert, commit. A rejected batch is
// published to the DLQ instead, and then committed.
func (f *Flusher) Flush(ctx context.Context, b Batch) error {
	if err := f.Committer.Commit(ctx, b.TP, b.First, IntentMetadata(b.End)); err != nil {
		return fmt.Errorf("save intent: %w", err)
	}

	start := time.Now()
	var all Prepared
	undecodable := 0
	for _, r := range b.Records {
		if r.Undecodable {
			// The DLQ is at-least-once: a replay publishes it again.
			if err := f.publish(ctx, b, r, "undecodable", nil); err != nil {
				return err
			}
			undecodable++
			continue
		}
		all.Add(r.Offset, r.Events, f.SampleRate)
	}

	rejected, err := f.insert(ctx, b, all)
	if err != nil {
		return err
	}

	if err := f.Committer.Commit(ctx, b.TP, b.End+1, ""); err != nil {
		return fmt.Errorf("commit: %w", err)
	}

	// Reported only after the commit, so retries are not counted twice.
	if f.OnFlush != nil {
		st := Stats{Undecodable: undecodable, Duration: time.Since(start)}
		if rejected {
			for _, r := range b.Records {
				if !r.Undecodable {
					st.Rejected += len(r.Events)
					st.RejectedRecords++
				}
			}
		} else {
			st.Written = len(all.Valid)
			st.Invalid = map[string]int{}
			for _, d := range all.Dead {
				st.Invalid[d.Reason]++
			}
		}
		f.OnFlush(st)
	}
	return nil
}

// insert writes the batch, dead-lettering all of it if the database rejects it.
func (f *Flusher) insert(ctx context.Context, b Batch, p Prepared) (rejected bool, err error) {
	token := b.Token()
	valid, rows, dead := p.Valid, p.Rows, p.Dead
	steps := []struct {
		name string
		n    int
		run  func() error
	}{
		{TableCounters, len(valid), func() error { return f.Store.InsertCounters(ctx, token, counters.Aggregate(valid)) }},
		{TableRows, len(rows), func() error { return f.Store.InsertRows(ctx, token, rows) }},
		{TableDeadLetters, len(dead), func() error { return f.Store.InsertDeadLetters(ctx, token, dead) }},
	}
	var inserted []string
	for _, step := range steps {
		if step.n == 0 {
			continue
		}
		err := step.run()
		if errors.Is(err, ErrRejected) {
			return true, f.reject(ctx, b, inserted, err)
		}
		if err != nil {
			return false, fmt.Errorf("insert %s: %w", step.name, err)
		}
		inserted = append(inserted, step.name)
	}
	return false, nil
}

func (f *Flusher) reject(ctx context.Context, b Batch, inserted []string, cause error) error {
	for _, r := range b.Records {
		if r.Undecodable {
			continue // already published
		}
		if err := f.publish(ctx, b, r, cause.Error(), inserted); err != nil {
			return err
		}
	}
	if f.OnReject != nil {
		f.OnReject(b, cause)
	}
	return nil
}

func (f *Flusher) publish(ctx context.Context, b Batch, r Record, reason string, inserted []string) error {
	err := f.DLQ.Publish(ctx, DeadRecord{
		TP: b.TP, Offset: r.Offset, Value: r.Value, Reason: reason, Token: b.Token(), Inserted: inserted,
	})
	if err != nil {
		return fmt.Errorf("publish to dlq: %w", err)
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

// Package flush turns Kafka records into replay-safe database inserts.
//
// Before inserting, the offset range of a batch is saved in the commit metadata.
// After a crash, exactly that range is rebuilt, so it gets the same
// deduplication token and ClickHouse drops whatever it already has.
package flush

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/event"
)

// NoIntent means no insert is waiting to be confirmed.
const NoIntent int64 = -1

type TopicPartition struct {
	Topic     string
	Partition int32
}

// Record is one decoded Kafka record.
type Record struct {
	Offset      int64
	Events      []event.Event
	Value       []byte // the raw record, kept for the dead-letter topic
	Undecodable bool
	Arrived     time.Time
}

// Batch covers the offsets First to End inclusive. Records may not fill the
// range if retention removed some of them.
type Batch struct {
	TP         TopicPartition
	First, End int64
	Records    []Record
}

// Token identifies the batch to ClickHouse.
func (b Batch) Token() string {
	return fmt.Sprintf("%s:%d:%d:%d", b.TP.Topic, b.TP.Partition, b.First, b.End)
}

// IntentMetadata is the commit metadata that records a batch's end offset.
func IntentMetadata(end int64) string { return "end=" + strconv.FormatInt(end, 10) }

// ParseIntent reads commit metadata written by IntentMetadata.
func ParseIntent(metadata string) (int64, error) {
	if metadata == "" {
		return NoIntent, nil
	}
	s, ok := strings.CutPrefix(metadata, "end=")
	end, err := strconv.ParseInt(s, 10, 64)
	if !ok || err != nil || end < 0 {
		return 0, fmt.Errorf("unrecognized commit metadata %q", metadata)
	}
	return end, nil
}

type Policy struct {
	MaxEvents int
	MaxWait   time.Duration
}

// Batcher buffers one partition's records and decides where batches end.
// It is not safe for concurrent use.
type Batcher struct {
	tp      TopicPartition
	policy  Policy
	next    int64 // first offset of the next batch, or -1 if nothing is committed
	pending int64 // end of an unconfirmed batch, or NoIntent
	buf     []Record
	events  int
}

// NewBatcher starts from the group's committed offset (-1 if none) and the end
// offset saved with it.
func NewBatcher(tp TopicPartition, p Policy, committed, pending int64) *Batcher {
	if pending < committed {
		pending = NoIntent
	}
	return &Batcher{tp: tp, policy: p, next: committed, pending: pending}
}

// Add appends records in offset order.
func (b *Batcher) Add(records ...Record) {
	for _, r := range records {
		b.buf = append(b.buf, r)
		b.events += len(r.Events)
	}
}

// Buffered is the number of events waiting to be batched.
func (b *Batcher) Buffered() int { return b.events }

// Next returns the next batch if one is due.
func (b *Batcher) Next(now time.Time) (Batch, bool) {
	if len(b.buf) == 0 {
		return Batch{}, false
	}
	if b.pending != NoIntent {
		return b.replay()
	}
	events := 0
	for i, r := range b.buf {
		events += len(r.Events)
		if events >= b.policy.MaxEvents {
			return b.take(i+1, r.Offset), true
		}
	}
	if now.Sub(b.buf[0].Arrived) >= b.policy.MaxWait {
		return b.take(len(b.buf), b.buf[len(b.buf)-1].Offset), true
	}
	return Batch{}, false
}

// replay ignores size and age: only the saved range reproduces the old token.
func (b *Batcher) replay() (Batch, bool) {
	if b.buf[len(b.buf)-1].Offset < b.pending {
		return Batch{}, false
	}
	n := 0
	for n < len(b.buf) && b.buf[n].Offset <= b.pending {
		n++
	}
	end := b.pending
	b.pending = NoIntent
	return b.take(n, end), true
}

func (b *Batcher) take(n int, end int64) Batch {
	first := b.next
	if first < 0 {
		first = b.buf[0].Offset
	}
	out := Batch{TP: b.tp, First: first, End: end, Records: b.buf[:n:n]}
	for _, r := range out.Records {
		b.events -= len(r.Events)
	}
	b.buf = b.buf[n:]
	b.next = end + 1
	return out
}

// Full reports that fetching should pause. It is never true during a replay,
// because the rest of the saved range still has to arrive.
func (b *Batcher) Full() bool {
	return b.pending == NoIntent && b.events >= 2*b.policy.MaxEvents
}

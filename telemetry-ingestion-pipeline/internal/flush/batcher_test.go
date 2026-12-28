package flush

import (
	"testing"
	"time"

	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/event"
)

var (
	tp = TopicPartition{Topic: "cache.events.v1", Partition: 3}
	t0 = time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)
)

// rec builds a record holding n valid miss events.
func rec(offset int64, n int) Record {
	r := Record{Offset: offset, Arrived: t0}
	for i := range n {
		r.Events = append(r.Events, event.Event{
			TS: t0, Tenant: "acme", InvocationID: "3f2b8c1e-9d4a-4f6b-8a2e-1c5d7e9f0a1b",
			RequestID: uint64(offset)*1000 + uint64(i) + 1, Mnemonic: "Javac",
			Method: event.MethodGetActionResult, Outcome: event.OutcomeMiss,
		})
	}
	return r
}

var policy = Policy{MaxEvents: 10, MaxWait: 5 * time.Second}

func assertRange(t *testing.T, b Batch, first, end int64, records int) {
	t.Helper()
	if b.First != first || b.End != end || len(b.Records) != records {
		t.Fatalf("batch [%d,%d] with %d records, want [%d,%d] with %d",
			b.First, b.End, len(b.Records), first, end, records)
	}
}

func TestFlushesWhenEventCountReached(t *testing.T) {
	b := NewBatcher(tp, policy, 100, NoIntent)
	b.Add(rec(100, 6))
	if _, ok := b.Next(t0); ok {
		t.Fatal("flushed below the size limit")
	}
	b.Add(rec(101, 6), rec(102, 1))
	got, ok := b.Next(t0)
	if !ok {
		t.Fatal("expected a batch")
	}
	assertRange(t, got, 100, 101, 2) // cut at the record that reaches the limit
	if b.Buffered() != 1 {
		t.Fatalf("buffered events = %d, want 1", b.Buffered())
	}
}

func TestFlushesQuietPartitionWhenOldestRecordAges(t *testing.T) {
	b := NewBatcher(tp, policy, 100, NoIntent)
	b.Add(rec(100, 1))
	if _, ok := b.Next(t0.Add(4 * time.Second)); ok {
		t.Fatal("flushed too early")
	}
	got, ok := b.Next(t0.Add(5 * time.Second))
	if !ok {
		t.Fatal("expected a batch")
	}
	assertRange(t, got, 100, 100, 1)
}

func TestUnknownCommittedOffsetStartsAtFirstRecord(t *testing.T) {
	b := NewBatcher(tp, policy, -1, NoIntent)
	b.Add(rec(42, 10))
	got, _ := b.Next(t0)
	assertRange(t, got, 42, 42, 1)
}

func TestReplayRebuildsTheSavedRangeExactly(t *testing.T) {
	b := NewBatcher(tp, policy, 100, 102)
	b.Add(rec(100, 20), rec(101, 1)) // already over the size limit
	if _, ok := b.Next(t0.Add(time.Hour)); ok {
		t.Fatal("flushed before the whole saved range arrived")
	}
	b.Add(rec(102, 1), rec(103, 1))
	got, ok := b.Next(t0)
	if !ok {
		t.Fatal("expected the replay batch")
	}
	assertRange(t, got, 100, 102, 3)

	// After the replay, normal rules apply again, starting at the next offset.
	next, ok := b.Next(t0.Add(5 * time.Second))
	if !ok {
		t.Fatal("expected the following batch")
	}
	assertRange(t, next, 103, 103, 1)
}

func TestReplayKeepsSavedRangeWhenRetentionRemovedRecords(t *testing.T) {
	b := NewBatcher(tp, policy, 100, 102)
	b.Add(rec(102, 1))
	got, ok := b.Next(t0)
	if !ok {
		t.Fatal("expected a batch")
	}
	assertRange(t, got, 100, 102, 1)
}

func TestToken(t *testing.T) {
	got := Batch{TP: tp, First: 100, End: 102}.Token()
	if want := "cache.events.v1:3:100:102"; got != want {
		t.Fatalf("Token() = %q, want %q", got, want)
	}
}

func TestParseIntent(t *testing.T) {
	for in, want := range map[string]int64{"": NoIntent, "end=0": 0, IntentMetadata(77): 77} {
		got, err := ParseIntent(in)
		if err != nil || got != want {
			t.Fatalf("ParseIntent(%q) = %d, %v; want %d", in, got, err, want)
		}
	}
	// Metadata we did not write must fail loudly, not silently change the token.
	for _, in := range []string{"garbage", "end=", "end=-4", "end=1x"} {
		if _, err := ParseIntent(in); err == nil {
			t.Fatalf("ParseIntent(%q) succeeded", in)
		}
	}
}

func TestFullSignalsBackpressureButNeverDuringReplay(t *testing.T) {
	b := NewBatcher(tp, policy, 100, NoIntent)
	b.Add(rec(100, 19))
	if b.Full() {
		t.Fatal("full below twice the batch size")
	}
	b.Add(rec(101, 1))
	if !b.Full() {
		t.Fatal("expected full")
	}

	// Pausing during a replay could stop the saved range from ever arriving.
	replay := NewBatcher(tp, policy, 100, 500)
	replay.Add(rec(100, 100))
	if replay.Full() {
		t.Fatal("a replaying batcher must keep fetching")
	}
}

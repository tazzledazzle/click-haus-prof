package flush

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/counters"
	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/event"
)

// fake stands in for Kafka commits and ClickHouse, including token dedup.
type fake struct {
	calls    []string
	offset   int64
	metadata string
	seen     map[string]bool
	counted  uint64
	rows     []Row
	dead     []DeadLetter
	dlq      []DeadRecord
	rejectOn string // the call whose data is refused
	failOn   string // the call that fails
}

func newFake() *fake { return &fake{offset: -1, seen: map[string]bool{}} }

func (f *fake) call(name string) error {
	f.calls = append(f.calls, name)
	if name == f.failOn {
		return errors.New("boom")
	}
	if name == f.rejectOn {
		return Rejected(errors.New("bad data"))
	}
	return nil
}

func (f *fake) once(table, token string) bool {
	k := table + "/" + token
	if f.seen[k] {
		return false
	}
	f.seen[k] = true
	return true
}

func (f *fake) Commit(_ context.Context, _ TopicPartition, offset int64, md string) error {
	name := "commit-done"
	if md != "" {
		name = "commit-intent"
	}
	if err := f.call(name); err != nil {
		return err
	}
	f.offset, f.metadata = offset, md
	return nil
}

func (f *fake) InsertCounters(_ context.Context, token string, rows []counters.Row) error {
	if err := f.call("counters"); err != nil {
		return err
	}
	if f.once("counters", token) {
		for _, r := range rows {
			f.counted += r.Count
		}
	}
	return nil
}

func (f *fake) InsertRows(_ context.Context, token string, rows []Row) error {
	if err := f.call("rows"); err != nil {
		return err
	}
	if f.once("rows", token) {
		f.rows = append(f.rows, rows...)
	}
	return nil
}

func (f *fake) InsertDeadLetters(_ context.Context, token string, d []DeadLetter) error {
	if err := f.call("deadletters"); err != nil {
		return err
	}
	if f.once("dead", token) {
		f.dead = append(f.dead, d...)
	}
	return nil
}

func (f *fake) Publish(_ context.Context, d DeadRecord) error {
	if err := f.call("dlq"); err != nil {
		return err
	}
	f.dlq = append(f.dlq, d)
	return nil
}

func flusher(f *fake) *Flusher {
	return &Flusher{Committer: f, Store: f, DLQ: f, SampleRate: 20}
}

func batch(records ...Record) Batch {
	return Batch{TP: tp, First: records[0].Offset, End: records[len(records)-1].Offset, Records: records}
}

func TestFlushSavesIntentBeforeInsertingAndCommitsAfter(t *testing.T) {
	f := newFake()
	if err := flusher(f).Flush(context.Background(), batch(rec(100, 2), rec(101, 1))); err != nil {
		t.Fatal(err)
	}
	want := []string{"commit-intent", "counters", "rows", "commit-done"}
	if !slices.Equal(f.calls, want) {
		t.Fatalf("calls = %v, want %v", f.calls, want)
	}
	if f.offset != 102 || f.metadata != "" || f.counted != 3 || len(f.rows) != 3 {
		t.Fatalf("offset=%d metadata=%q counted=%d rows=%d", f.offset, f.metadata, f.counted, len(f.rows))
	}
}

func TestNothingIsInsertedIfIntentCannotBeSaved(t *testing.T) {
	f := newFake()
	f.failOn = "commit-intent"
	if err := flusher(f).Flush(context.Background(), batch(rec(100, 1))); err == nil {
		t.Fatal("expected an error")
	}
	if !slices.Equal(f.calls, []string{"commit-intent"}) {
		t.Fatalf("calls = %v", f.calls)
	}
}

func TestCrashAtAnyStepThenReplayCountsEachEventOnce(t *testing.T) {
	for _, step := range []string{"counters", "rows", "commit-done"} {
		t.Run(step, func(t *testing.T) {
			f := newFake()
			f.offset = 100
			// The first batch is below the size limit, so age cuts it. A restart
			// without the saved range would cut somewhere else.
			all := []Record{rec(100, 3), rec(101, 3), rec(102, 3), rec(103, 3)}

			first := NewBatcher(tp, policy, f.offset, NoIntent)
			first.Add(all[0], all[1])
			b, _ := first.Next(t0.Add(time.Minute))
			f.failOn = step
			if err := flusher(f).Flush(context.Background(), b); err == nil {
				t.Fatal("expected the injected failure")
			}

			// Restart: state comes only from what was committed. More records
			// are now available than before the crash.
			f.failOn = ""
			pending, err := ParseIntent(f.metadata)
			if err != nil {
				t.Fatal(err)
			}
			restarted := NewBatcher(tp, policy, f.offset, pending)
			restarted.Add(all...)
			for {
				b, ok := restarted.Next(t0.Add(time.Minute))
				if !ok {
					break
				}
				if err := flusher(f).Flush(context.Background(), b); err != nil {
					t.Fatal(err)
				}
			}
			if f.counted != 12 || len(f.rows) != 12 || f.offset != 104 {
				t.Fatalf("counted=%d rows=%d offset=%d, want 12/12/104", f.counted, len(f.rows), f.offset)
			}
		})
	}
}

func TestInvalidAndUndecodableRecordsAreSetAside(t *testing.T) {
	f := newFake()
	mixed := rec(100, 2)
	mixed.Events[1].Outcome = "maybe"
	bad := Record{Offset: 101, Value: []byte("junk"), Undecodable: true}

	if err := flusher(f).Flush(context.Background(), batch(mixed, bad)); err != nil {
		t.Fatal(err)
	}
	if f.counted != 1 || len(f.rows) != 1 || len(f.dlq) != 1 || f.dlq[0].Reason != "undecodable" {
		t.Fatalf("counted=%d rows=%d dlq=%+v", f.counted, len(f.rows), f.dlq)
	}
	if len(f.dead) != 1 || f.dead[0].Reason != "bad_outcome" || f.dead[0].Offset != 100 {
		t.Fatalf("dead letters = %+v", f.dead)
	}
}

func TestMissingTenantBecomesUnknownAndCountersPrecedeSampling(t *testing.T) {
	f := newFake()
	r := rec(100, 200)
	for i := range r.Events {
		r.Events[i].Outcome = event.OutcomeHit
		r.Events[i].Tenant = ""
	}
	if err := flusher(f).Flush(context.Background(), batch(r)); err != nil {
		t.Fatal(err)
	}
	if f.counted != 200 {
		t.Fatalf("counted = %d, want all 200 hits", f.counted)
	}
	if len(f.rows) == 0 || len(f.rows) >= 50 {
		t.Fatalf("stored %d rows, want roughly 1 in 20", len(f.rows))
	}
	for _, row := range f.rows {
		if row.SampleRate != 20 || row.Tenant != event.UnknownTenant {
			t.Fatal(fmt.Sprintf("bad row %+v", row))
		}
	}
}

func TestFlushWithRetryRepeatsUntilSuccessOrCancel(t *testing.T) {
	f := newFake()
	f.failOn = "counters"
	fl := flusher(f)
	attempts := 0
	fl.OnError = func(error) {
		if attempts++; attempts == 3 {
			f.failOn = ""
		}
	}
	fl.Backoff = time.Millisecond
	if err := fl.FlushWithRetry(context.Background(), batch(rec(100, 1))); err != nil || attempts != 3 {
		t.Fatalf("err=%v attempts=%d", err, attempts)
	}

	f.failOn = "counters"
	ctx, cancel := context.WithCancel(context.Background())
	fl.OnError = func(error) { cancel() }
	if err := fl.FlushWithRetry(ctx, batch(rec(200, 1))); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
}

func TestRejectedBatchGoesToDLQAndTheOffsetMovesOn(t *testing.T) {
	// inserted tells whoever replays the DLQ which tables already have the data.
	for step, inserted := range map[string]string{"counters": "", "rows": "counters", "deadletters": "counters,rows"} {
		t.Run(step, func(t *testing.T) {
			f := newFake()
			f.rejectOn = step
			a, b := rec(100, 2), rec(101, 1)
			a.Value, b.Value = []byte("a"), []byte("b")
			a.Events[1].Outcome = "maybe" // so that there is a dead letter to insert
			var reported error
			fl := flusher(f)
			fl.OnReject = func(_ Batch, err error) { reported = err }

			if err := fl.Flush(context.Background(), batch(a, b)); err != nil {
				t.Fatal(err)
			}
			if f.offset != 102 || f.metadata != "" {
				t.Fatalf("offset=%d metadata=%q, want 102 and none", f.offset, f.metadata)
			}
			if len(f.dlq) != 2 || string(f.dlq[0].Value) != "a" || string(f.dlq[1].Value) != "b" {
				t.Fatalf("dlq = %+v", f.dlq)
			}
			d := f.dlq[0]
			if d.Offset != 100 || d.Token != "cache.events.v1:3:100:101" || strings.Join(d.Inserted, ",") != inserted || d.Reason == "" {
				t.Fatalf("dead record = %+v, want inserted %q", d, inserted)
			}
			if reported == nil {
				t.Fatal("the rejection was not reported")
			}
		})
	}
}

func TestRejectedBatchIsNotCommittedUntilItIsInTheDLQ(t *testing.T) {
	f := newFake()
	f.rejectOn, f.failOn = "counters", "dlq"
	r := rec(100, 1)
	r.Value = []byte("a")
	if err := flusher(f).Flush(context.Background(), batch(r)); err == nil {
		t.Fatal("expected an error")
	}
	if f.offset != 100 || f.metadata == "" {
		t.Fatalf("offset=%d metadata=%q, want the saved intent", f.offset, f.metadata)
	}
}

func TestUndecodableRecordIsPublishedOnceWhenItsBatchIsRejected(t *testing.T) {
	f := newFake()
	f.rejectOn = "counters"
	bad := Record{Offset: 101, Value: []byte("junk"), Undecodable: true}
	good := rec(100, 1)
	good.Value = []byte("a")
	if err := flusher(f).Flush(context.Background(), batch(good, bad)); err != nil {
		t.Fatal(err)
	}
	if len(f.dlq) != 2 {
		t.Fatalf("dlq = %+v, want one entry per record", f.dlq)
	}
}

func TestStatsAreReportedOncePerCommittedBatch(t *testing.T) {
	f := newFake()
	var got []Stats
	fl := flusher(f)
	fl.OnFlush = func(s Stats) { got = append(got, s) }
	r := rec(100, 3)
	r.Events[0].Outcome = "maybe"
	bad := Record{Offset: 101, Value: []byte("x"), Undecodable: true}

	f.failOn = "commit-done" // a failed attempt must not be counted
	if err := fl.Flush(context.Background(), batch(r, bad)); err == nil || len(got) != 0 {
		t.Fatalf("err=%v stats=%+v", err, got)
	}
	f.failOn = ""
	if err := fl.Flush(context.Background(), batch(r, bad)); err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Written != 2 || got[0].Invalid["bad_outcome"] != 1 || got[0].Undecodable != 1 {
		t.Fatalf("stats = %+v", got)
	}

	f.rejectOn = "counters"
	r2 := rec(200, 4)
	r2.Value = []byte("y")
	if err := fl.Flush(context.Background(), batch(r2)); err != nil {
		t.Fatal(err)
	}
	if s := got[1]; s.Written != 0 || s.Rejected != 4 || s.RejectedRecords != 1 {
		t.Fatalf("stats = %+v", s)
	}
}

package replay

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/counters"
	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/event"
	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/flush"
)

type source struct {
	items []Item
	acked []string
}

func (s *source) Next(context.Context) (Item, bool, error) {
	if len(s.items) == 0 {
		return Item{}, false, nil
	}
	it := s.items[0]
	s.items = s.items[1:]
	return it, true, nil
}

func (s *source) Ack(_ context.Context, it Item) error {
	s.acked = append(s.acked, it.Source)
	return nil
}

type store struct {
	inserts []string // "table token"
	counted uint64
	err     error
}

func (s *store) InsertCounters(_ context.Context, token string, rows []counters.Row) error {
	if s.err != nil {
		return s.err
	}
	s.inserts = append(s.inserts, "counters "+token)
	for _, r := range rows {
		s.counted += r.Count
	}
	return nil
}

func (s *store) InsertRows(_ context.Context, token string, _ []flush.Row) error {
	s.inserts = append(s.inserts, "rows "+token)
	return s.err
}

func (s *store) InsertDeadLetters(_ context.Context, token string, _ []flush.DeadLetter) error {
	s.inserts = append(s.inserts, "deadletters "+token)
	return s.err
}

func decode(b []byte) (ev []event.Event, err error) { return ev, json.Unmarshal(b, &ev) }

// item holds two valid misses and, when bad, one invalid event.
func item(source string, bad bool, inserted ...string) Item {
	e := event.Event{
		TS: time.Unix(1700000000, 0), Tenant: "acme", InvocationID: "3f2b8c1e-9d4a-4f6b-8a2e-1c5d7e9f0a1b",
		RequestID: 1, Mnemonic: "Javac", Method: event.MethodGetActionResult, Outcome: event.OutcomeMiss,
	}
	events := []event.Event{e, e}
	events[1].RequestID = 2
	if bad {
		x := e
		x.Outcome = "maybe"
		events = append(events, x)
	}
	v, _ := json.Marshal(events)
	return Item{Source: source, Value: v, Inserted: inserted, Reason: "batch rejected: x"}
}

func replayer(src *source, st *store, apply bool) *Replayer {
	return &Replayer{Source: src, Store: st, Decode: decode, SampleRate: 20, Apply: apply}
}

func TestDryRunChangesNothing(t *testing.T) {
	src, st := &source{items: []Item{item("t/0/5", false)}}, &store{}
	sum, err := replayer(src, st, false).Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(st.inserts) != 0 || len(src.acked) != 0 {
		t.Fatalf("inserts=%v acked=%v", st.inserts, src.acked)
	}
	if sum.Records != 1 || sum.Events != 2 {
		t.Fatalf("summary = %+v", sum)
	}
}

func TestTablesThatAlreadyHoldTheBatchAreSkipped(t *testing.T) {
	src, st := &source{items: []Item{item("t/0/5", true, "counters")}}, &store{}
	if _, err := replayer(src, st, true).Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	// The token comes from the record's origin, so running twice is harmless.
	want := []string{"rows replay:t/0/5", "deadletters replay:t/0/5"}
	if !slices.Equal(st.inserts, want) || !slices.Equal(src.acked, []string{"t/0/5"}) {
		t.Fatalf("inserts=%v acked=%v", st.inserts, src.acked)
	}
}

func TestNothingInsertedYetMeansEveryTableIsWritten(t *testing.T) {
	src, st := &source{items: []Item{item("t/0/5", false)}}, &store{}
	if _, err := replayer(src, st, true).Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if st.counted != 2 || !slices.Equal(st.inserts, []string{"counters replay:t/0/5", "rows replay:t/0/5"}) {
		t.Fatalf("counted=%d inserts=%v", st.counted, st.inserts)
	}
}

func TestStopsAtARecordThatStillFails(t *testing.T) {
	for name, cause := range map[string]error{
		"still rejected": flush.Rejected(errors.New("x")),
		"outage":         errors.New("connection refused"),
	} {
		src := &source{items: []Item{item("t/0/5", false), item("t/0/6", false)}}
		if _, err := replayer(src, &store{err: cause}, true).Run(context.Background()); err == nil {
			t.Fatalf("%s: expected an error", name)
		}
		if len(src.acked) != 0 || len(src.items) != 1 {
			t.Fatalf("%s: acked=%v left=%d", name, src.acked, len(src.items))
		}
	}
}

func TestSkipRejectedMovesPastRejectionsButNotOutages(t *testing.T) {
	src := &source{items: []Item{item("t/0/5", false)}}
	r := replayer(src, &store{err: flush.Rejected(errors.New("x"))}, true)
	r.SkipRejected = true
	sum, err := r.Run(context.Background())
	if err != nil || sum.StillRejected != 1 || len(src.acked) != 1 {
		t.Fatalf("err=%v summary=%+v acked=%v", err, sum, src.acked)
	}

	src = &source{items: []Item{item("t/0/5", false)}}
	r = replayer(src, &store{err: errors.New("connection refused")}, true)
	r.SkipRejected = true
	if _, err := r.Run(context.Background()); err == nil || len(src.acked) != 0 {
		t.Fatalf("an outage must stop the run: err=%v acked=%v", err, src.acked)
	}
}

func TestUndecodableRecordsAreReportedAndPassedOver(t *testing.T) {
	src, st := &source{items: []Item{{Source: "t/0/1", Value: []byte("junk"), Reason: "undecodable"}}}, &store{}
	sum, err := replayer(src, st, true).Run(context.Background())
	if err != nil || sum.Undecodable != 1 || len(st.inserts) != 0 || len(src.acked) != 1 {
		t.Fatalf("err=%v summary=%+v", err, sum)
	}
}

func TestRecordWithoutSourceHeaderStopsTheRun(t *testing.T) {
	src := &source{items: []Item{item("", false)}}
	if _, err := replayer(src, &store{}, true).Run(context.Background()); err == nil {
		t.Fatal("expected an error: without an origin there is no stable token")
	}
}

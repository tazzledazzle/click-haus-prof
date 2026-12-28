package consume

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/counters"
	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/event"
	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/flush"
)

const (
	topic = "cache.events.v1"
	dlq   = "cache.events.dlq"
	group = "ingester"
)

// store deduplicates by token, like ClickHouse with a dedup window.
type store struct {
	mu       sync.Mutex
	seen     map[string]bool
	counted  uint64
	rows     int
	failRows bool
	reject   bool // refuse row inserts as bad data
}

func (s *store) InsertCounters(_ context.Context, token string, rows []counters.Row) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.seen["c"+token] {
		s.seen["c"+token] = true
		for _, r := range rows {
			s.counted += r.Count
		}
	}
	return nil
}

func (s *store) InsertRows(_ context.Context, token string, rows []flush.Row) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failRows {
		return errors.New("clickhouse is down")
	}
	if s.reject {
		return flush.Rejected(errors.New("too many partitions"))
	}
	if !s.seen["r"+token] {
		s.seen["r"+token] = true
		s.rows += len(rows)
	}
	return nil
}

func (s *store) InsertDeadLetters(context.Context, string, []flush.DeadLetter) error { return nil }

func (s *store) totals() (uint64, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.counted, s.rows
}

func decodeJSON(b []byte) (ev []event.Event, err error) { return ev, json.Unmarshal(b, &ev) }

func cluster(t *testing.T) ([]string, *kgo.Client) {
	t.Helper()
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, topic, dlq))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	cl, err := kgo.NewClient(kgo.SeedBrokers(c.ListenAddrs()...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	return c.ListenAddrs(), cl
}

func produce(t *testing.T, cl *kgo.Client, values ...[]byte) {
	t.Helper()
	for _, v := range values {
		if err := cl.ProduceSync(context.Background(), &kgo.Record{Topic: topic, Value: v}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
}

func events(n int) []byte {
	ev := make([]event.Event, n)
	for i := range ev {
		ev[i] = event.Event{
			TS: time.Unix(1700000000, 0), Tenant: "acme", InvocationID: "3f2b8c1e-9d4a-4f6b-8a2e-1c5d7e9f0a1b",
			RequestID: uint64(i) + 1, Mnemonic: "Javac", Method: event.MethodGetActionResult, Outcome: event.OutcomeMiss,
		}
	}
	b, _ := json.Marshal(ev)
	return b
}

// start runs a consumer and returns a function that stops it.
func start(t *testing.T, brokers []string, s *store) func() {
	t.Helper()
	c, err := New(Config{
		Brokers: brokers, Group: group, Topic: topic, DLQTopic: dlq,
		Policy:     flush.Policy{MaxEvents: 10, MaxWait: 100 * time.Millisecond},
		SampleRate: 20,
	}, decodeJSON, s)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	return sync.OnceFunc(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Run: %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Error("consumer did not stop")
		}
	})
}

func committed(t *testing.T, cl *kgo.Client) (int64, string) {
	t.Helper()
	resp, err := kadm.NewClient(cl).FetchOffsets(context.Background(), group)
	if err != nil {
		t.Fatal(err)
	}
	o, ok := resp.Lookup(topic, 0)
	if !ok {
		return -1, ""
	}
	return o.At, o.Metadata
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatalf("timed out waiting for %s", what)
}

func TestConsumesInsertsAndCommits(t *testing.T) {
	brokers, cl := cluster(t)
	produce(t, cl, events(6), events(6), events(3))
	s := &store{seen: map[string]bool{}}
	stop := start(t, brokers, s)
	defer stop()

	eventually(t, "the final commit", func() bool {
		at, md := committed(t, cl)
		return at == 3 && md == ""
	})
	if c, r := s.totals(); c != 15 || r != 15 {
		t.Fatalf("counted=%d rows=%d, want 15/15", c, r)
	}
}

func TestRestartAfterFailedInsertCountsEachEventOnce(t *testing.T) {
	brokers, cl := cluster(t)
	// Below the size limit, so the first batch is cut by age.
	produce(t, cl, events(3), events(3))
	s := &store{seen: map[string]bool{}, failRows: true}
	stop := start(t, brokers, s)
	defer stop()

	// Counters are written, detail rows are not: the worst point to die.
	eventually(t, "the counter insert", func() bool { c, _ := s.totals(); return c == 6 })
	stop()
	if at, md := committed(t, cl); at != 0 || md != "end=1" {
		t.Fatalf("committed %d %q, want 0 \"end=1\"", at, md)
	}

	produce(t, cl, events(3), events(3))
	s.mu.Lock()
	s.failRows = false
	s.mu.Unlock()
	defer start(t, brokers, s)()

	eventually(t, "the final commit", func() bool {
		at, md := committed(t, cl)
		return at == 4 && md == ""
	})
	if c, r := s.totals(); c != 12 || r != 12 {
		t.Fatalf("counted=%d rows=%d, want 12/12", c, r)
	}
}

func TestUndecodableRecordGoesToDLQ(t *testing.T) {
	brokers, cl := cluster(t)
	produce(t, cl, []byte("junk"), events(1))
	s := &store{seen: map[string]bool{}}
	defer start(t, brokers, s)()

	reader, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics(dlq))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	got := reader.PollFetches(ctx).Records()
	if len(got) != 1 || string(got[0].Value) != "junk" {
		t.Fatalf("dlq records = %v", got)
	}
}

func TestRejectedBatchReachesDLQWithReplayHeadersAndConsumptionContinues(t *testing.T) {
	brokers, cl := cluster(t)
	value := events(3)
	produce(t, cl, value)
	s := &store{seen: map[string]bool{}, reject: true}
	defer start(t, brokers, s)()

	reader, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics(dlq))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	got := reader.PollFetches(ctx).Records()
	if len(got) != 1 || string(got[0].Value) != string(value) {
		t.Fatalf("dlq records = %v", got)
	}
	headers := map[string]string{}
	for _, h := range got[0].Headers {
		headers[h.Key] = string(h.Value)
	}
	want := map[string]string{
		"source": "cache.events.v1/0/0", "token": "cache.events.v1:0:0:0", "inserted": "counters",
		"reason": "batch rejected: too many partitions",
	}
	if !maps.Equal(headers, want) {
		t.Fatalf("headers = %v, want %v", headers, want)
	}

	eventually(t, "the offset to move on", func() bool {
		at, md := committed(t, cl)
		return at == 1 && md == ""
	})
}

type recorder struct {
	mu      sync.Mutex
	written int
}

func (r *recorder) Flushed(s flush.Stats) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.written += s.Written
}

func (r *recorder) Failed(error) {}

func TestReportsCommittedBatchesToTheObserver(t *testing.T) {
	brokers, cl := cluster(t)
	produce(t, cl, events(4))
	obs := &recorder{}
	c, err := New(Config{
		Brokers: brokers, Group: group, Topic: topic, DLQTopic: dlq,
		Policy:   flush.Policy{MaxEvents: 10, MaxWait: 50 * time.Millisecond},
		Observer: obs,
	}, decodeJSON, &store{seen: map[string]bool{}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	eventually(t, "the observer", func() bool {
		obs.mu.Lock()
		defer obs.mu.Unlock()
		return obs.written == 4
	})
	cancel()
	<-done
}

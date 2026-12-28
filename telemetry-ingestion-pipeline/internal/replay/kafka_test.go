package replay

import (
	"context"
	"testing"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
)

const topic = "cache.events.dlq"

func TestKafkaSourceReadsHeadersAndResumesAfterAck(t *testing.T) {
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, topic))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	cl, err := kgo.NewClient(kgo.SeedBrokers(c.ListenAddrs()...))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx := context.Background()
	h := func(k, v string) kgo.RecordHeader { return kgo.RecordHeader{Key: k, Value: []byte(v)} }
	for _, src := range []string{"a/0/1", "a/0/2"} {
		err := cl.ProduceSync(ctx, &kgo.Record{Topic: topic, Value: []byte(src), Headers: []kgo.RecordHeader{
			h("source", src), h("reason", "r"), h("inserted", "counters,rows"),
		}}).FirstErr()
		if err != nil {
			t.Fatal(err)
		}
	}

	read := func(ack int) []string {
		t.Helper()
		s, err := NewKafkaSource(ctx, c.ListenAddrs(), topic, "replay")
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		var got []string
		for {
			it, ok, err := s.Next(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if !ok {
				return got
			}
			if it.Reason != "r" || len(it.Inserted) != 2 {
				t.Fatalf("item = %+v", it)
			}
			got = append(got, it.Source)
			if len(got) <= ack {
				if err := s.Ack(ctx, it); err != nil {
					t.Fatal(err)
				}
			}
		}
	}

	if got := read(0); len(got) != 2 {
		t.Fatalf("first read = %v", got)
	}
	if got := read(1); len(got) != 2 { // nothing was acked by the first read
		t.Fatalf("second read = %v", got)
	}
	if got := read(0); len(got) != 1 || got[0] != "a/0/2" {
		t.Fatalf("after one ack = %v, want only a/0/2", got)
	}
}

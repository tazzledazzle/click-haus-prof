package replay

import (
	"context"
	"fmt"
	"strings"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// KafkaSource reads a dead-letter topic from the last acknowledged position up
// to the end as it was when opened. Only one replay should run at a time.
type KafkaSource struct {
	client *kgo.Client
	admin  *kadm.Client
	topic  string
	group  string
	ends   map[int32]int64 // partitions that still have records to read
	buf    []*kgo.Record
}

func NewKafkaSource(ctx context.Context, brokers []string, topic, group string) (*KafkaSource, error) {
	meta, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		return nil, err
	}
	defer meta.Close()
	admin := kadm.NewClient(meta)
	starts, err := admin.ListStartOffsets(ctx, topic)
	if err != nil {
		return nil, fmt.Errorf("start offsets: %w", err)
	}
	ends, err := admin.ListEndOffsets(ctx, topic)
	if err != nil {
		return nil, fmt.Errorf("end offsets: %w", err)
	}
	if err := ends.Error(); err != nil {
		return nil, fmt.Errorf("end offsets: %w", err)
	}
	done, err := admin.FetchOffsets(ctx, group)
	if err != nil {
		return nil, fmt.Errorf("committed offsets: %w", err)
	}

	s := &KafkaSource{topic: topic, group: group, ends: map[int32]int64{}}
	from := map[int32]kgo.Offset{}
	ends.Each(func(end kadm.ListedOffset) {
		at := int64(0)
		if start, ok := starts.Lookup(topic, end.Partition); ok {
			at = start.Offset
		}
		if o, ok := done.Lookup(topic, end.Partition); ok && o.At > at {
			at = o.At
		}
		if at < end.Offset {
			s.ends[end.Partition] = end.Offset
			from[end.Partition] = kgo.NewOffset().At(at)
		}
	})
	s.client, err = kgo.NewClient(kgo.SeedBrokers(brokers...),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: from}))
	if err != nil {
		return nil, err
	}
	s.admin = kadm.NewClient(s.client)
	return s, nil
}

func (s *KafkaSource) Close() { s.client.Close() }

func (s *KafkaSource) Next(ctx context.Context) (Item, bool, error) {
	for {
		for len(s.buf) > 0 {
			r := s.buf[0]
			s.buf = s.buf[1:]
			end, open := s.ends[r.Partition]
			if !open || r.Offset >= end {
				continue
			}
			if r.Offset == end-1 {
				delete(s.ends, r.Partition)
			}
			it := Item{Value: r.Value, part: r.Partition, position: r.Offset}
			for _, h := range r.Headers {
				switch v := string(h.Value); h.Key {
				case "source":
					it.Source = v
				case "reason":
					it.Reason = v
				case "inserted":
					if v != "" {
						it.Inserted = strings.Split(v, ",")
					}
				}
			}
			return it, true, nil
		}
		if len(s.ends) == 0 {
			return Item{}, false, nil
		}
		fetches := s.client.PollFetches(ctx)
		if err := fetches.Err(); err != nil {
			return Item{}, false, err
		}
		s.buf = fetches.Records()
	}
}

// Ack records that everything up to and including it is done.
func (s *KafkaSource) Ack(ctx context.Context, it Item) error {
	offsets := kadm.Offsets{}
	offsets.AddOffset(s.topic, it.part, it.position+1, -1)
	resp, err := s.admin.CommitOffsets(ctx, s.group, offsets)
	if err != nil {
		return err
	}
	return resp.Error()
}

// Package consume connects Kafka partitions to the flush protocol.
package consume

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/event"
	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/flush"
)

type Config struct {
	Brokers    []string
	Group      string
	Topic      string
	DLQTopic   string
	Policy     flush.Policy
	SampleRate uint16
	Observer   Observer // optional
}

// Observer is told about flush outcomes, for metrics.
type Observer interface {
	Flushed(flush.Stats)
	Failed(error)
}

// Decoder turns a Kafka record value into events.
type Decoder func([]byte) ([]event.Event, error)

type committedState struct {
	offset   int64
	metadata string
}

// Consumer runs one worker per assigned partition. It implements
// flush.Committer and flush.DLQ.
type Consumer struct {
	cfg     Config
	client  *kgo.Client
	decode  Decoder
	flusher *flush.Flusher
	fatal   chan error

	mu      sync.Mutex // guards workers and offsets
	workers map[int32]*worker
	offsets map[int32]committedState
}

type worker struct {
	mu      sync.Mutex // guards batcher and paused
	batcher *flush.Batcher
	paused  bool
	notify  chan struct{}
	cancel  context.CancelFunc
	done    chan struct{}
}

func New(cfg Config, decode Decoder, store flush.Store) (*Consumer, error) {
	c := &Consumer{
		cfg: cfg, decode: decode, fatal: make(chan error, 1),
		workers: map[int32]*worker{}, offsets: map[int32]committedState{},
	}
	c.flusher = &flush.Flusher{
		Committer: c, Store: store, DLQ: c, SampleRate: cfg.SampleRate,
		OnError: func(err error) {
			slog.Error("flush failed, retrying", "err", err)
			if cfg.Observer != nil {
				cfg.Observer.Failed(err)
			}
		},
		OnReject: func(b flush.Batch, err error) {
			slog.Error("batch rejected and sent to the dead-letter topic", "token", b.Token(), "err", err)
		},
	}
	if cfg.Observer != nil {
		c.flusher.OnFlush = cfg.Observer.Flushed
	}
	client, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		// Rebalance callbacks never run while records are being dispatched.
		kgo.BlockRebalanceOnPoll(),
		kgo.OnOffsetsFetched(c.onOffsetsFetched),
		kgo.OnPartitionsRevoked(c.onRevoked),
		kgo.OnPartitionsLost(c.onRevoked),
	)
	if err != nil {
		return nil, fmt.Errorf("kafka client: %w", err)
	}
	c.client = client
	return c, nil
}

// Run consumes until ctx ends. It closes the client before returning.
func (c *Consumer) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer func() {
		cancel()
		c.stopWorkers(nil)
		c.client.CloseAllowingRebalance()
	}()
	for {
		fetches := c.client.PollFetches(ctx)
		if ctx.Err() != nil || fetches.IsClientClosed() {
			return nil
		}
		select {
		case err := <-c.fatal:
			return err
		default:
		}
		fetches.EachError(func(t string, p int32, err error) {
			slog.Error("fetch failed", "topic", t, "partition", p, "err", err)
		})
		var dispatchErr error
		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			if len(p.Records) > 0 && dispatchErr == nil {
				dispatchErr = c.dispatch(ctx, p.Partition, p.Records)
			}
		})
		if dispatchErr != nil {
			return dispatchErr
		}
		c.client.AllowRebalance()
	}
}

// dispatch decodes records and hands them to the partition's worker. It never blocks.
func (c *Consumer) dispatch(ctx context.Context, partition int32, records []*kgo.Record) error {
	decoded := make([]flush.Record, len(records))
	for i, r := range records {
		rec := flush.Record{Offset: r.Offset, Value: r.Value, Arrived: time.Now()}
		events, err := c.decode(r.Value)
		if err != nil {
			rec.Undecodable = true
		} else {
			rec.Events = events
		}
		decoded[i] = rec
	}

	w, err := c.worker(ctx, partition)
	if err != nil {
		return err
	}
	w.mu.Lock()
	w.batcher.Add(decoded...)
	if !w.paused && w.batcher.Full() {
		c.client.PauseFetchPartitions(map[string][]int32{c.cfg.Topic: {partition}})
		w.paused = true
	}
	w.mu.Unlock()
	select {
	case w.notify <- struct{}{}:
	default:
	}
	return nil
}

func (c *Consumer) worker(ctx context.Context, partition int32) (*worker, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if w := c.workers[partition]; w != nil {
		return w, nil
	}
	state, ok := c.offsets[partition]
	if !ok {
		state = committedState{offset: -1}
	}
	pending, err := flush.ParseIntent(state.metadata)
	if err != nil {
		return nil, fmt.Errorf("partition %d: %w", partition, err)
	}
	ctx, cancel := context.WithCancel(ctx)
	w := &worker{
		batcher: flush.NewBatcher(flush.TopicPartition{Topic: c.cfg.Topic, Partition: partition},
			c.cfg.Policy, state.offset, pending),
		notify: make(chan struct{}, 1), cancel: cancel, done: make(chan struct{}),
	}
	c.workers[partition] = w
	go c.work(ctx, partition, w)
	return w, nil
}

func (c *Consumer) work(ctx context.Context, partition int32, w *worker) {
	defer close(w.done)
	tick := time.NewTicker(max(c.cfg.Policy.MaxWait/4, 10*time.Millisecond))
	defer tick.Stop()
	for ctx.Err() == nil {
		w.mu.Lock()
		batch, ok := w.batcher.Next(time.Now())
		if w.paused && !w.batcher.Full() {
			c.client.ResumeFetchPartitions(map[string][]int32{c.cfg.Topic: {partition}})
			w.paused = false
		}
		w.mu.Unlock()
		if ok {
			if err := c.flusher.FlushWithRetry(ctx, batch); err != nil {
				return // only a canceled context ends the retries
			}
			continue
		}
		select {
		case <-ctx.Done():
		case <-w.notify:
		case <-tick.C:
		}
	}
}

// stopWorkers cancels and waits for the given partitions, or all when nil.
func (c *Consumer) stopWorkers(partitions []int32) {
	c.mu.Lock()
	if partitions == nil {
		for p := range c.workers {
			partitions = append(partitions, p)
		}
	}
	var stopping []*worker
	for _, p := range partitions {
		if w := c.workers[p]; w != nil {
			w.cancel()
			stopping = append(stopping, w)
			delete(c.workers, p)
		}
		delete(c.offsets, p)
	}
	c.mu.Unlock()
	for _, w := range stopping {
		<-w.done
	}
}

func (c *Consumer) onRevoked(_ context.Context, cl *kgo.Client, revoked map[string][]int32) {
	if parts := revoked[c.cfg.Topic]; len(parts) > 0 {
		c.stopWorkers(parts)
		cl.ResumeFetchPartitions(revoked) // a pause would outlive the assignment
	}
}

// onOffsetsFetched keeps the commit metadata, which the client otherwise discards.
func (c *Consumer) onOffsetsFetched(_ context.Context, _ *kgo.Client, resp *kmsg.OffsetFetchResponse) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	store := func(partition int32, offset int64, metadata *string) {
		s := committedState{offset: offset}
		if metadata != nil && offset >= 0 {
			s.metadata = *metadata
		}
		c.offsets[partition] = s
	}
	// Only one topic is consumed, so every entry belongs to it.
	for _, t := range resp.Topics {
		for _, p := range t.Partitions {
			store(p.Partition, p.Offset, p.Metadata)
		}
	}
	for _, g := range resp.Groups {
		for _, t := range g.Topics {
			for _, p := range t.Partitions {
				store(p.Partition, p.Offset, p.Metadata)
			}
		}
	}
	return nil
}

// Commit implements flush.Committer.
func (c *Consumer) Commit(ctx context.Context, tp flush.TopicPartition, offset int64, metadata string) error {
	// The client puts its member ID in the metadata unless it is overwritten.
	ctx = kgo.PreCommitFnContext(ctx, func(req *kmsg.OffsetCommitRequest) error {
		for i := range req.Topics {
			for j := range req.Topics[i].Partitions {
				req.Topics[i].Partitions[j].Metadata = &metadata
			}
		}
		return nil
	})
	var result error
	c.client.CommitOffsetsSync(ctx,
		map[string]map[int32]kgo.EpochOffset{tp.Topic: {tp.Partition: {Epoch: -1, Offset: offset}}},
		func(_ *kgo.Client, _ *kmsg.OffsetCommitRequest, resp *kmsg.OffsetCommitResponse, err error) {
			if err != nil {
				result = err
				return
			}
			var codes []error
			for _, t := range resp.Topics {
				for _, p := range t.Partitions {
					codes = append(codes, kerr.ErrorForCode(p.ErrorCode))
				}
			}
			result = errors.Join(codes...)
		})
	return result
}

// Publish implements flush.DLQ. The headers carry what a replay needs to know.
func (c *Consumer) Publish(ctx context.Context, r flush.DeadRecord) error {
	header := func(k, v string) kgo.RecordHeader { return kgo.RecordHeader{Key: k, Value: []byte(v)} }
	return c.client.ProduceSync(ctx, &kgo.Record{
		Topic: c.cfg.DLQTopic, Value: r.Value,
		Headers: []kgo.RecordHeader{
			header("source", fmt.Sprintf("%s/%d/%d", r.TP.Topic, r.TP.Partition, r.Offset)),
			header("token", r.Token),
			header("reason", r.Reason),
			header("inserted", strings.Join(r.Inserted, ",")),
		},
	}).FirstErr()
}

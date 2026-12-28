// Package chwriter inserts batches into ClickHouse with deduplication tokens.
package chwriter

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/counters"
	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/flush"
)

type Options struct {
	Addr, Database, Username, Password string
}

// Writer implements flush.Store.
type Writer struct{ conn driver.Conn }

func Open(ctx context.Context, o Options) (*Writer, error) {
	conn, err := clickhouse.Open(&clickhouse.Options{
		Addr: []string{o.Addr},
		Auth: clickhouse.Auth{Database: o.Database, Username: o.Username, Password: o.Password},
	})
	if err != nil {
		return nil, fmt.Errorf("open clickhouse: %w", err)
	}
	if err := conn.Ping(ctx); err != nil {
		return nil, fmt.Errorf("ping clickhouse: %w", err)
	}
	return &Writer{conn: conn}, nil
}

func (w *Writer) InsertCounters(ctx context.Context, token string, rows []counters.Row) error {
	return w.insert(ctx, token,
		"INSERT INTO action_counters (hour, tenant, instance, repo, mnemonic, method, outcome, cnt, bytes)",
		len(rows), func(i int) []any {
			r := rows[i]
			return []any{r.Hour, r.Tenant, r.Instance, r.Repo, r.Mnemonic, r.Method, r.Outcome, r.Count, r.Bytes}
		})
}

func (w *Writer) InsertRows(ctx context.Context, token string, rows []flush.Row) error {
	return w.insert(ctx, token,
		"INSERT INTO action_requests (ts, tenant, invocation_id, request_id, instance, repo, mnemonic, method, outcome, blob_size, latency_ms, queue_ms, sample_rate)",
		len(rows), func(i int) []any {
			r := rows[i]
			return []any{r.TS, r.Tenant, r.InvocationID, r.RequestID, r.Instance, r.Repo, r.Mnemonic,
				r.Method, r.Outcome, r.BlobSize, r.LatencyMS, r.QueueMS, r.SampleRate}
		})
}

func (w *Writer) InsertDeadLetters(ctx context.Context, token string, rows []flush.DeadLetter) error {
	encoded := make([]string, len(rows))
	for i, r := range rows {
		b, err := json.Marshal(r.Event)
		if err != nil {
			return fmt.Errorf("encode dead letter: %w", err)
		}
		encoded[i] = string(b)
	}
	return w.insert(ctx, token, "INSERT INTO dead_letter_events (kafka_offset, reason, event)",
		len(rows), func(i int) []any { return []any{rows[i].Offset, rows[i].Reason, encoded[i]} })
}

// insert sends n rows as one block. The settings are explicit because server
// defaults for deduplication differ between ClickHouse versions.
func (w *Writer) insert(ctx context.Context, token, query string, n int, row func(int) []any) error {
	ctx = clickhouse.Context(ctx, clickhouse.WithSettings(clickhouse.Settings{
		"async_insert":               0,
		"insert_deduplication_token": token,
		"deduplicate_blocks_in_dependent_materialized_views": 1,
	}))
	batch, err := w.conn.PrepareBatch(ctx, query)
	if err != nil {
		return err
	}
	defer batch.Close()
	for i := range n {
		if err := batch.Append(row(i)...); err != nil {
			return err
		}
	}
	return classify(batch.Send())
}

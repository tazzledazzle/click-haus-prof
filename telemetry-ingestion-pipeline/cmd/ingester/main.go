// Command ingester moves cache events from Kafka into ClickHouse.
package main

import (
	"cmp"
	"context"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/chwriter"
	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/consume"
	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/flush"
	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/otlp"
)

func main() {
	if err := run(); err != nil {
		slog.Error("ingester stopped", "err", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	env := func(key, fallback string) string { return cmp.Or(os.Getenv(key), fallback) }
	store, err := chwriter.Open(ctx, chwriter.Options{
		Addr:     env("CLICKHOUSE_ADDR", "localhost:19000"),
		Database: env("CLICKHOUSE_DATABASE", "telemetry"),
		Username: env("CLICKHOUSE_USER", "gbj"),
		Password: os.Getenv("CLICKHOUSE_PASSWORD"),
	})
	if err != nil {
		return err
	}
	consumer, err := consume.New(consume.Config{
		Brokers:    strings.Split(env("KAFKA_BROKERS", "localhost:19092"), ","),
		Group:      env("KAFKA_GROUP", "ingester"),
		Topic:      env("KAFKA_TOPIC", "cache.events.v1"),
		DLQTopic:   env("KAFKA_DLQ_TOPIC", "cache.events.dlq"),
		Policy:     flush.Policy{MaxEvents: 20_000, MaxWait: 5 * time.Second},
		SampleRate: 20,
	}, otlp.Decode, store)
	if err != nil {
		return err
	}
	slog.Info("ingester running")
	return consumer.Run(ctx)
}

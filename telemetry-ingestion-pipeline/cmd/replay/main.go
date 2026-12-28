// Command replay re-inserts dead-lettered records. It is a dry run unless
// -apply is given.
package main

import (
	"cmp"
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/chwriter"
	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/otlp"
	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/replay"
)

func main() {
	if err := run(); err != nil {
		slog.Error("replay stopped", "err", err)
		os.Exit(1)
	}
}

func run() error {
	apply := flag.Bool("apply", false, "write to ClickHouse; without it nothing changes")
	skip := flag.Bool("skip-rejected", false, "move past records ClickHouse still refuses")
	flag.Parse()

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
	source, err := replay.NewKafkaSource(ctx, strings.Split(env("KAFKA_BROKERS", "localhost:19092"), ","),
		env("KAFKA_DLQ_TOPIC", "cache.events.dlq"), "gbj-dlq-replay")
	if err != nil {
		return err
	}
	defer source.Close()

	r := &replay.Replayer{
		Source: source, Store: store, Decode: otlp.Decode, SampleRate: 20,
		Apply: *apply, SkipRejected: *skip, Report: func(line string) { fmt.Println(line) },
	}
	sum, err := r.Run(ctx)
	mode := "dry run, nothing changed"
	if *apply {
		mode = "applied"
	}
	fmt.Printf("%s: %+v\n", mode, sum)
	return err
}

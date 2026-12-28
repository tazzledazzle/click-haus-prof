// Command ingester moves cache events from Kafka into ClickHouse.
package main

import (
	"cmp"
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/chwriter"
	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/consume"
	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/flush"
	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/metrics"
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
	observed := metrics.New()
	ready := &atomic.Bool{}
	go serve(env("METRICS_ADDR", ":9090"), observed, ready)

	consumer, err := consume.New(consume.Config{
		Brokers:    strings.Split(env("KAFKA_BROKERS", "localhost:19092"), ","),
		Group:      env("KAFKA_GROUP", "ingester"),
		Topic:      env("KAFKA_TOPIC", "cache.events.v1"),
		DLQTopic:   env("KAFKA_DLQ_TOPIC", "cache.events.dlq"),
		Policy:     flush.Policy{MaxEvents: 20_000, MaxWait: 5 * time.Second},
		SampleRate: 20,
		Observer:   observed,
	}, otlp.Decode, store)
	if err != nil {
		return err
	}
	ready.Store(true)
	slog.Info("ingester running")
	return consumer.Run(ctx)
}

// serve exposes metrics and probes. The process is useless to operate blind,
// so a failure to listen ends it.
func serve(addr string, m *metrics.Ingester, ready *atomic.Bool) {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", m.Handler())
	mux.HandleFunc("GET /healthz", func(http.ResponseWriter, *http.Request) {})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !ready.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	})
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	slog.Error("metrics server stopped", "err", srv.ListenAndServe())
	os.Exit(1)
}

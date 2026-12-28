// Command genbuild sends synthetic cache events to an OTLP endpoint.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/event"
	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/gen"
	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/otlp"
)

func main() {
	target := flag.String("target", "localhost:14317", "OTLP gRPC endpoint (plaintext, local use)")
	rate := flag.Float64("rate", 1000, "events per second")
	duration := flag.Duration("duration", 30*time.Second, "run length")
	seed := flag.Uint64("seed", 42, "random seed")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	conn, err := grpc.NewClient(*target, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		slog.Error("connect", "err", err)
		os.Exit(1)
	}
	defer conn.Close()
	client := plogotlp.NewGRPCClient(conn)

	stats := gen.Run(ctx, gen.New(*seed), []gen.Stage{{Duration: *duration, From: *rate, To: *rate}},
		func(ctx context.Context, events []event.Event) error {
			ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			resp, err := client.Export(ctx, plogotlp.NewExportRequestFromLogs(otlp.Logs(events)))
			if err == nil && resp.PartialSuccess().RejectedLogRecords() > 0 {
				err = errors.New(resp.PartialSuccess().ErrorMessage())
			}
			if err != nil {
				slog.Warn("export failed", "err", err)
			}
			return err
		})

	fmt.Printf("sent=%d dropped=%d failed=%d by_outcome=%v\n",
		stats.Sent, stats.Dropped, stats.Failed, stats.SentByOutcome)
}

package chwriter

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/ClickHouse/clickhouse-go/v2"

	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/flush"
)

func TestOnlyErrorsCausedByTheDataAreRejections(t *testing.T) {
	server := func(code int32, msg string) error {
		return fmt.Errorf("send: %w", &clickhouse.Exception{Code: code, Message: msg})
	}
	tests := []struct {
		name     string
		err      error
		rejected bool
	}{
		{"constraint violated", server(469, "Constraint `c` for table t is violated"), true},
		{"value out of range", server(321, "value is out of range"), true},
		{"too many partitions in one block", server(252, "Too many partitions for single INSERT block (more than 100)"), true},
		// Same code, but the server is just behind on merges.
		{"too many parts", server(252, "Too many parts (3000). Merges are processing slower than inserts"), false},
		{"missing table", server(60, "Table telemetry.action_counters does not exist"), false},
		{"bad password", server(516, "Authentication failed"), false},
		{"unknown code", server(9999, "?"), false},
		{"network", errors.New("connection refused"), false},
		{"canceled", context.Canceled, false},
	}
	for _, tt := range tests {
		got := classify(tt.err)
		if errors.Is(got, flush.ErrRejected) != tt.rejected {
			t.Errorf("%s: rejected=%v, want %v", tt.name, !tt.rejected, tt.rejected)
		}
		if !errors.Is(got, tt.err) {
			t.Errorf("%s: cause was lost", tt.name)
		}
	}
}

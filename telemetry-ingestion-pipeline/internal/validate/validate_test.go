package validate

import (
	"testing"
	"time"

	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/event"
)

func valid() event.Event {
	return event.Event{
		TS: time.Unix(1700000000, 0), Tenant: "acme",
		InvocationID: "3f2b8c1e-9d4a-4f6b-8a2e-1c5d7e9f0a1b", RequestID: 1,
		Mnemonic: "Javac", Method: event.MethodGetActionResult, Outcome: event.OutcomeHit,
	}
}

func TestReason(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*event.Event)
		want   string
	}{
		{"valid", func(*event.Event) {}, ""},
		{"empty repo is allowed", func(e *event.Event) { e.Repo = "" }, ""},
		{"zero time", func(e *event.Event) { e.TS = time.Time{} }, "missing_timestamp"},
		{"epoch time", func(e *event.Event) { e.TS = time.Unix(0, 0) }, "missing_timestamp"},
		{"bad uuid", func(e *event.Event) { e.InvocationID = "nope" }, "bad_invocation_id"},
		{"no mnemonic", func(e *event.Event) { e.Mnemonic = "" }, "missing_mnemonic"},
		{"bad method", func(e *event.Event) { e.Method = "Put" }, "bad_method"},
		{"bad outcome", func(e *event.Event) { e.Outcome = "maybe" }, "bad_outcome"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := valid()
			tt.mutate(&e)
			if got := Reason(e); got != tt.want {
				t.Fatalf("Reason() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestMissingRequestID(t *testing.T) {
	e := valid()
	e.RequestID = 0
	if got := Reason(e); got != "missing_request_id" {
		t.Fatalf("Reason() = %q", got)
	}
}

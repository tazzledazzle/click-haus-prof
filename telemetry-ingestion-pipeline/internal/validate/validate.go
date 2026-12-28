// Package validate decides whether an event may enter the database.
package validate

import (
	"github.com/google/uuid"

	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/event"
)

// Reason returns why e is invalid, or "" when it is valid. The values are used
// as metric labels, so the set must stay small and fixed.
func Reason(e event.Event) string {
	switch {
	case e.TS.Unix() <= 0:
		return "missing_timestamp"
	case uuid.Validate(e.InvocationID) != nil:
		return "bad_invocation_id"
	case e.RequestID == 0:
		return "missing_request_id"
	case e.Mnemonic == "":
		return "missing_mnemonic"
	case e.Method != event.MethodGetActionResult && e.Method != event.MethodExecute:
		return "bad_method"
	}
	switch e.Outcome {
	case event.OutcomeHit, event.OutcomeMiss, event.OutcomeExecuted, event.OutcomeError:
		return ""
	}
	return "bad_outcome"
}

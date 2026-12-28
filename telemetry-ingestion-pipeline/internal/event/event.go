// Package event is the contract shared by the generator and the ingester.
package event

import "time"

const (
	OutcomeHit      = "hit"
	OutcomeMiss     = "miss"
	OutcomeExecuted = "executed"
	OutcomeError    = "error"

	MethodGetActionResult = "GetActionResult"
	MethodExecute         = "Execute"

	UnknownTenant = "unknown"
)

// Event is one cache or execution request.
type Event struct {
	TS           time.Time
	Tenant       string
	InvocationID string
	RequestID    uint64
	Instance     string
	Repo         string // empty means unattributed
	Mnemonic     string
	Method       string
	Outcome      string
	BlobSize     uint64
	LatencyMS    uint32
	QueueMS      *uint32 // nil when not reported
}

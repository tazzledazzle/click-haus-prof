// Package sample chooses which detail rows are stored.
package sample

import (
	"encoding/binary"
	"hash/fnv"

	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/event"
)

// Decide reports whether to store e and the sample rate to record on its row.
// The decision depends only on the event, so a replay selects the same rows.
func Decide(e event.Event, n uint16) (rate uint16, keep bool) {
	if e.Outcome != event.OutcomeHit || n <= 1 {
		return 1, true
	}
	h := fnv.New64a()
	h.Write([]byte(e.InvocationID))
	var id [8]byte
	binary.LittleEndian.PutUint64(id[:], e.RequestID)
	h.Write(id[:])
	return n, h.Sum64()%uint64(n) == 0
}

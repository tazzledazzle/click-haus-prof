package flush

import (
	"time"

	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/event"
	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/sample"
	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/validate"
)

// Names used in the DLQ "inserted" header.
const (
	TableCounters    = "counters"
	TableRows        = "rows"
	TableDeadLetters = "deadletters"
)

// Prepared is what one or more records turn into before insertion.
type Prepared struct {
	Valid []event.Event // counted before sampling
	Rows  []Row
	Dead  []DeadLetter
}

// Add validates and samples one record's events. The result depends only on
// the input, so ingest and replay agree.
func (p *Prepared) Add(offset int64, events []event.Event, sampleRate uint16) {
	for _, e := range events {
		if e.Tenant == "" {
			e.Tenant = event.UnknownTenant
		}
		if reason := validate.Reason(e); reason != "" {
			p.Dead = append(p.Dead, DeadLetter{Offset: offset, Reason: reason, Event: e})
			continue
		}
		p.Valid = append(p.Valid, e)
		if rate, keep := sample.Decide(e, sampleRate); keep {
			p.Rows = append(p.Rows, Row{Event: e, SampleRate: rate})
		}
	}
}

// Stats describes a committed batch, in events unless noted.
type Stats struct {
	Written         int
	Invalid         map[string]int // by validation reason
	Undecodable     int            // records
	Rejected        int
	RejectedRecords int
	Duration        time.Duration
}

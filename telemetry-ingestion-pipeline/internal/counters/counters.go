// Package counters computes exact hourly counts before sampling.
package counters

import (
	"cmp"
	"slices"
	"time"

	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/event"
)

type Key struct {
	Hour     time.Time
	Tenant   string
	Instance string
	Repo     string
	Mnemonic string
	Method   string
	Outcome  string
}

type Row struct {
	Key
	Count uint64
	Bytes uint64
}

// Aggregate groups events into counter rows, in a deterministic order.
func Aggregate(events []event.Event) []Row {
	sums := make(map[Key]*Row)
	for _, e := range events {
		k := Key{
			Hour: e.TS.UTC().Truncate(time.Hour), Tenant: e.Tenant, Instance: e.Instance,
			Repo: e.Repo, Mnemonic: e.Mnemonic, Method: e.Method, Outcome: e.Outcome,
		}
		r := sums[k]
		if r == nil {
			r = &Row{Key: k}
			sums[k] = r
		}
		r.Count++
		r.Bytes += e.BlobSize
	}
	rows := make([]Row, 0, len(sums))
	for _, r := range sums {
		rows = append(rows, *r)
	}
	slices.SortFunc(rows, func(a, b Row) int {
		return cmp.Or(a.Hour.Compare(b.Hour), cmp.Compare(a.Tenant, b.Tenant),
			cmp.Compare(a.Instance, b.Instance), cmp.Compare(a.Repo, b.Repo),
			cmp.Compare(a.Mnemonic, b.Mnemonic), cmp.Compare(a.Method, b.Method),
			cmp.Compare(a.Outcome, b.Outcome))
	})
	return rows
}

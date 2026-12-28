package metrics

import (
	"errors"
	"io"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/flush"
)

func scrape(t *testing.T, m *Ingester) string {
	t.Helper()
	w := httptest.NewRecorder()
	m.Handler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	b, err := io.ReadAll(w.Body)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func assertHas(t *testing.T, body string, lines ...string) {
	t.Helper()
	for _, l := range lines {
		if !strings.Contains(body, l+"\n") {
			t.Errorf("missing %q", l)
		}
	}
}

func TestAlertedCountersExistBeforeAnythingHappens(t *testing.T) {
	// An alert on increase() misses the first event if the series did not exist.
	assertHas(t, scrape(t, New()),
		"gbj_rejected_batches_total 0",
		"gbj_flush_errors_total 0",
		`gbj_dlq_records_total{kind="rejected"} 0`,
		`gbj_dlq_records_total{kind="undecodable"} 0`)
}

func TestRecordsFlushOutcomes(t *testing.T) {
	m := New()
	m.Flushed(flush.Stats{Written: 10, Invalid: map[string]int{"bad_outcome": 2}, Undecodable: 1, Duration: time.Second})
	m.Flushed(flush.Stats{Rejected: 7, RejectedRecords: 3})
	m.Failed(errors.New("x"))
	assertHas(t, scrape(t, m),
		`gbj_events_total{reason="",result="written"} 10`,
		`gbj_events_total{reason="bad_outcome",result="invalid"} 2`,
		`gbj_events_total{reason="",result="rejected"} 7`,
		`gbj_dlq_records_total{kind="undecodable"} 1`,
		`gbj_dlq_records_total{kind="rejected"} 3`,
		"gbj_rejected_batches_total 1",
		"gbj_flush_errors_total 1",
		"gbj_flush_batch_events_count 2")
}

package metrics

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// A dashboard or alert that names a metric nobody exports is silently empty.
func TestDashboardsAndAlertsUseOnlyExportedMetrics(t *testing.T) {
	files, err := filepath.Glob("../../charts/dashboards/files/*.json")
	if err != nil {
		t.Fatal(err)
	}
	if len(files) == 0 {
		t.Fatal("no dashboards found")
	}
	files = append(files, "../../charts/ingester/files/alerts.yaml")

	exported := scrape(t, New())
	name := regexp.MustCompile(`\bgbj_[a-z_]*[a-z]`)
	suffix := regexp.MustCompile(`_(bucket|sum|count)$`)
	used := 0
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range name.FindAllString(string(b), -1) {
			used++
			if !strings.Contains(exported, "# TYPE "+suffix.ReplaceAllString(m, "")+" ") {
				t.Errorf("%s uses %s, which is not exported", filepath.Base(f), m)
			}
		}
	}
	if used == 0 {
		t.Fatal("no gbj_ metrics referenced")
	}
}

// Read from a running Collector 0.167.0 with this config: it adds no _total
// suffix. Check again when the Collector version changes.
var collectorMetrics = map[string]bool{
	"otelcol_receiver_accepted_log_records":       true,
	"otelcol_receiver_refused_log_records":        true,
	"otelcol_exporter_send_failed_log_records":    true,
	"otelcol_exporter_enqueue_failed_log_records": true,
	"otelcol_exporter_queue_size":                 true,
	"otelcol_exporter_queue_capacity":             true,
}

func TestDashboardsAndAlertsUseRealCollectorMetricNames(t *testing.T) {
	files, err := filepath.Glob("../../charts/dashboards/files/*.json")
	if err != nil {
		t.Fatal(err)
	}
	name := regexp.MustCompile(`\botelcol_[a-z_]+`)
	for _, f := range append(files, "../../charts/ingester/files/alerts.yaml") {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range name.FindAllString(string(b), -1) {
			if !collectorMetrics[m] {
				t.Errorf("%s uses %s, which the Collector does not export", filepath.Base(f), m)
			}
		}
	}
}

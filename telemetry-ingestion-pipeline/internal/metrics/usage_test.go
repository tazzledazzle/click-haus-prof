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

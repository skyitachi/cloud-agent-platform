package metrics

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestMetricsHandler(t *testing.T) {
	CounterAdd("ccs_test_requests_total", "test counter", 2)
	GaugeSet("ccs_test_active", "test gauge", 1)
	Observe("ccs_test_duration_seconds", "test duration", 0.5)
	rec := httptest.NewRecorder()
	Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := rec.Body.String()
	for _, want := range []string{
		"ccs_test_requests_total 2",
		"ccs_test_active 1",
		"ccs_test_duration_seconds_sum 0.5",
		"ccs_test_duration_seconds_count 1",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("metrics missing %q:\n%s", want, body)
		}
	}
}

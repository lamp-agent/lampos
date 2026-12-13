package scheduler

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/pkg/telemetry"
)

func TestSchedulerScrapeAndPulseStatistics(t *testing.T) {
	t.Setenv("LAMP_METRICS_LISTEN", "")
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "memory")
	stop, err := telemetry.StartService(t.Context(), "lamp-scheduler", telemetry.Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	h := &Host{}
	h.ticks.Store(12)
	h.managedStreamsRetired.Store(2)
	handler := h.Handler(http.NotFoundHandler())
	telemetry.RecordOutbox(t.Context(), "DELIVERED")
	for _, tc := range []struct{ accept, want string }{
		{"text/plain", `lamp_outbox_deliveries_total{status="DELIVERED"} 1`},
		{"application/json", `"ticks":12`},
		{"application/json", `"managed_streams_retired":2`},
	} {
		req := httptest.NewRequest(http.MethodGet, "http://localhost/metrics", nil)
		req.RemoteAddr = "127.0.0.1:12345"
		req.Header.Set("Accept", tc.accept)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code != http.StatusOK || !strings.HasPrefix(w.Header().Get("Content-Type"), tc.accept) || !strings.Contains(w.Body.String(), tc.want) {
			t.Errorf("scrape for %s returned %d, body %s", tc.accept, w.Code, w.Body.String())
		}
	}
}

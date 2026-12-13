package telemetry

import (
	"encoding/json"
	"net/http/httptest"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"
)

func TestProductionDashboardUsesScrapedSeries(t *testing.T) {
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "prometheus")
	ctx := t.Context()
	provider, err := Init(ctx, "lamp-runtime", Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer provider.Shutdown(ctx)
	if !Enabled() || provider.Recorder != nil || provider.Reader != nil {
		t.Fatal("expected bounded metrics-only instrumentation")
	}
	RecordTTFT(ctx, time.Millisecond)
	RecordTTFA(ctx, time.Millisecond)
	RecordSandboxWake(ctx, "WARM", "docker", time.Millisecond)
	RecordTokens(ctx, "dot-default", 20, 10, 5)
	RecordRun(ctx, "dot-default", "USER_TURN", "COMPLETED")
	RecordIFCBlock(ctx, "test")
	RecordCacheDegraded(ctx, "fallback")
	unregister, err := ObserveSessionLockPool(ctx, func() (limit, open, inUse, waiting int64) {
		return 6, 1, 0, 0
	})
	if err != nil {
		t.Fatal(err)
	}
	defer unregister()
	RecordSessionLockAcquire(ctx, time.Millisecond, true)

	rec := httptest.NewRecorder()
	MetricsHandler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	if rec.Code != 200 {
		t.Fatalf("unexpected scrape response: %d", rec.Code)
	}
	exposed := map[string]bool{}
	for line := range strings.SplitSeq(rec.Body.String(), "\n") {
		if i := strings.IndexAny(line, "{ "); i > 0 {
			exposed[line[:i]] = true
		}
	}
	raw, err := os.ReadFile("../../deploy/helm/lampos/dashboards/lampos-overview.json")
	if err != nil {
		t.Fatal(err)
	}
	var dashboard struct {
		Panels []struct {
			Targets []struct{ Expr string }
		}
	}
	if err := json.Unmarshal(raw, &dashboard); err != nil || len(dashboard.Panels) == 0 {
		t.Fatal("invalid or empty dashboard", err)
	}
	series := regexp.MustCompile(`\blamp_[a-z_0-9]+\b`)
	for _, panel := range dashboard.Panels {
		for _, target := range panel.Targets {
			for _, name := range series.FindAllString(target.Expr, -1) {
				if name != "lamp_release" && !exposed[name] {
					t.Errorf("missing series %q in real Prometheus scrape", name)
				}
			}
		}
	}
}

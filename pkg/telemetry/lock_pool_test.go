package telemetry

import (
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api/traffic"
)

func TestSessionLockPoolScrape(t *testing.T) {
	memoryMetrics(t)
	ctx := t.Context()
	stop, err := ObserveSessionLockPool(ctx, func() (int64, int64, int64, int64) { return 6, 5, 4, 3 })
	if err != nil {
		t.Fatal(err)
	}
	RecordSessionLockAcquire(ctx, time.Millisecond, false)
	RecordSessionLockAcquire(ctx, 2*time.Millisecond, true)
	comp, err := traffic.ForOwner("app.drill_billing", "drill_participant")
	if err != nil {
		t.Fatal(err)
	}
	shadow, err := traffic.WithContext(ctx, comp)
	if err != nil {
		t.Fatal(err)
	}
	RecordSessionLockAcquire(shadow, time.Second, true)
	scrape := func() string {
		w := httptest.NewRecorder()
		MetricsHandler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
		return w.Body.String()
	}
	body := scrape()
	for _, line := range []string{
		`lamp_pg_lock_pool_connections{state="limit"} 6`,
		`lamp_pg_lock_pool_connections{state="open"} 5`,
		`lamp_pg_lock_pool_connections{state="in_use"} 4`,
		`lamp_pg_lock_pool_connections{state="waiting"} 3`,
		"lamp_pg_lock_pool_acquire_ms_count 2",
		"lamp_pg_lock_pool_acquire_ms_sum 3",
		"lamp_pg_lock_pool_rejected_total 1",
	} {
		if !strings.Contains(body, line+"\n") {
			t.Fatalf("missing %s in scrape:\n%s", line, body)
		}
	}
	stop()
	if strings.Contains(scrape(), "lamp_pg_lock_pool_connections") {
		t.Error("stopped lock pool still exported")
	}
}

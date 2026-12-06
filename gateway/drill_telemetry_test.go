package gateway

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/resilience"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

func TestDrillIngressExportsNoPreAuthOrModelTelemetry(t *testing.T) {
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "")
	p, err := telemetry.Init(t.Context(), "gateway-drill-test", telemetry.Config{Exporter: "memory", ContentCaptureMode: "FULL_DEV"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := p.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	f := newDrillIngressFixture(t, time.Minute)
	_, scoped := f.credentials(t, api.Scope{TenantID: "drill_trace", UserID: "drill_member"})
	scoped.Set("traceparent", "00-11111111111111111111111111111111-2222222222222222-01")
	scoped.Set("baggage", "user=external")
	bad := scoped.Clone()
	bad.Set(resilience.ChaosTokenHeader, "invalid")
	if code, _, err := f.call("POST", "/v1/me/bootstrap", "{}", bad); err != nil || code != http.StatusForbidden {
		t.Fatalf("bad signature: %d %v", code, err)
	}
	for _, req := range []struct{ path, body string }{{"/v1/me/bootstrap", "{}"}, {"/v1/me/dot/messages", `{"text":"private-drill-prompt"}`}} {
		if code, b, err := f.call("POST", req.path, req.body, scoped); err != nil || code != http.StatusOK {
			t.Fatalf("%s: %d %s %v", req.path, code, b, err)
		}
	}
	if spans := p.Recorder.Ended(); len(spans) != 0 {
		t.Fatalf("exported %d drill spans; first=%q", len(spans), spans[0].Name())
	}
	_, ordinary := f.credentials(t, api.Scope{TenantID: "test", UserID: "member"})
	if code, _, err := f.call("POST", "/v1/me/bootstrap", "{}", ordinary); err != nil || code != http.StatusOK {
		t.Fatalf("live control: %d %v", code, err)
	}
	if len(p.Recorder.Ended()) == 0 {
		t.Fatal("live request lost its trace")
	}
}

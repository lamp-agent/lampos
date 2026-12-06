package resilience_test

import (
	"errors"
	"net/http"
	"net/url"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/pkg/resilience"
)

func TestReservedQueryKeys(t *testing.T) {
	for _, raw := range []string{"traffic_class", "chaos_token=", "x=y&DrIlL_RuN=1&drill_run=2", "%74raffic_class=%zz", "ok=1;drill_run"} {
		if !resilience.MarkedQuery(&url.URL{RawQuery: raw}) {
			t.Fatal("missed reserved query key", raw)
		}
	}
	if resilience.MarkedQuery(&url.URL{RawQuery: "search=chaos_token&label=drill_run"}) {
		t.Fatal("ordinary query value interpreted as a drill")
	}
}

func TestRejectDrillMarkersOnLiveOwner(t *testing.T) {
	live := api.Scope{TenantID: "app.shop", UserID: "customer"}
	for _, h := range []http.Header{
		{"x-lamp-chaos-token": {}}, {"X-Lamp-Chaos-Token": {""}}, {"x-lamp-drill-run": {"drill_any"}},
		{"X-Lamp-Traffic-Class": {"drill-shadow"}}, {"x-lamp-chaos-token": {"token"}},
		{"X-Lamp-Traffic-Class": {"LIVE"}, "x-lamp-traffic-class": {"DRILL_SHADOW"}},
	} {
		if !resilience.MarkedRequest(h) {
			t.Fatal("guard missed header", h)
		}
		if _, _, err := resilience.InspectRequest(live, "shop", h); !errors.Is(err, api.ErrForbidden) {
			t.Fatal("admitted invalid marker", h, err)
		}
	}
	if resilience.MarkedRequest(http.Header{"Accept": {"application/json"}}) {
		t.Fatal("unmarked request classified as drill")
	}
	shadow := api.Scope{TenantID: "app.drill_shop", UserID: "drill_user"}
	h := http.Header{"X-Lamp-Chaos-Token": {"token"}, "X-Lamp-Drill-Run": {"drill_shop"}, "X-Lamp-Traffic-Class": {"DRILL_SHADOW"}}
	c, token, err := resilience.InspectRequest(shadow, "drill_shop", h)
	if err != nil || c.Class != traffic.DrillShadow || token != "token" {
		t.Fatal(c, err)
	}
	h.Set(resilience.DrillRunHeader, "drill_other")
	if _, _, err := resilience.InspectRequest(shadow, "drill_shop", h); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("accepted another drill", err)
	}
	if _, _, err := resilience.InspectRequest(shadow, "shop", nil); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("accepted live app", err)
	}
}

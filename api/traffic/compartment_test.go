package traffic_test

import (
	"context"
	"errors"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
)

func TestOwnersAndBoundContext(t *testing.T) {
	for _, tc := range []struct {
		tenant, user string
		class        traffic.Class
		app, drill   string
	}{
		{"tenant", "user", traffic.Live, "", ""},
		{"tenant", "alice ", traffic.Live, "", ""},
		{"tenant ", "alice", traffic.Live, "", ""},
		{"app.orders", "user", traffic.Live, "orders", ""},
		{"drill_a", "drill_user", traffic.DrillShadow, "", "drill_a"},
		{"app.drill_a", "drill_user", traffic.DrillShadow, "drill_a", "drill_a"},
	} {
		c, err := traffic.ForOwner(tc.tenant, tc.user)
		if err != nil || c.Class != tc.class || c.TenantID != tc.tenant || c.UserID != tc.user || c.AppID != tc.app || c.DrillID != tc.drill || c.Validate() != nil {
			t.Fatal(c, err)
		}
		ctx, err := traffic.WithContext(t.Context(), c)
		if err != nil {
			t.Fatal(err)
		}
		child := context.WithoutCancel(ctx)
		got, ok := traffic.FromContext(child)
		if !ok || got != c {
			t.Fatal(got, ok)
		}
		got.UserID = "other"
		if again, _ := traffic.FromContext(child); again != c {
			t.Fatal("context mutated via returned value")
		}
		if _, err := traffic.WithContext(child, got); !errors.Is(err, api.ErrForbidden) {
			t.Fatal("rebound owner", got, err)
		}
		if _, err := traffic.ForRequest(child, "other", "owner"); !errors.Is(err, api.ErrForbidden) {
			t.Fatal("request accessed a different owner", err)
		}
	}
	for _, parts := range [][2]string{{"drill_a", "user"}, {"app.real", "drill_user"}, {"app.drill_a", "user"}, {"app.__chaos_old", "user"},
		{"Tenant", "__DRILL_old"}, {"APP.drill_a", "user"}, {"drill_a", "Drill_x"}, {"drill_x:y", "drill_u"}, {"drill_x", "drill_a/"}, {"tenant", "drill_"},
		{" drill_x", "drill_user"}, {"app.drill_x", "drill_user "}, {"tenant", " __Drill_test "}} {
		if _, err := traffic.ForOwner(parts[0], parts[1]); !errors.Is(err, api.ErrForbidden) {
			t.Fatal("admitted mixed or reserved owner", parts, err)
		}
	}
}

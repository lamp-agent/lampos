package lifecycle

import (
	"context"
	"errors"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/computer/drivers"
)

func TestDrillCannotLoadOrRestorePersonalSnapshots(t *testing.T) {
	owner := api.Scope{TenantID: "drill_snap", UserID: "drill_alice"}
	c, err := traffic.ForOwner(owner.TenantID, owner.UserID)
	if err != nil {
		t.Fatal(err)
	}
	ctx, err := traffic.WithContext(t.Context(), c)
	if err != nil {
		t.Fatal(err)
	}
	var m Manager
	for _, target := range []api.Scope{owner, {TenantID: "live", UserID: "user"}} {
		if _, err := m.Get(ctx, target); !errors.Is(err, api.ErrForbidden) {
			t.Fatal(err)
		}
		if _, err := m.Wake(ctx, target); !errors.Is(err, api.ErrForbidden) {
			t.Fatal(err)
		}
		if on, err := m.WakeSpeculatively(ctx, target, 0); on || !errors.Is(err, api.ErrForbidden) {
			t.Fatal(err)
		}
		if err := m.WithActive(ctx, target, func(context.Context, drivers.Spec) error { t.Fatal("workspace restored"); return nil }); !errors.Is(err, api.ErrForbidden) {
			t.Fatal(err)
		}
		if err := m.Reset(ctx, target, "reset-fixture"); !errors.Is(err, api.ErrForbidden) {
			t.Fatal(err)
		}
	}
}

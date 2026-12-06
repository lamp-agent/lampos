package routing

import (
	"errors"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/api/traffic"
)

func TestDrillEdgeDirectoryAndTunnelDeniedBeforeIO(t *testing.T) {
	owner := api.Scope{TenantID: "drill_run", UserID: "drill_device"}
	comp, err := traffic.ForOwner(owner.TenantID, owner.UserID)
	if err != nil {
		t.Fatal(err)
	}
	ctx, err := traffic.WithContext(t.Context(), comp)
	if err != nil {
		t.Fatal(err)
	}
	for _, o := range []api.Scope{owner, {TenantID: "live", UserID: "owner"}} {
		for _, d := range []Directory{NewMemoryDirectory(), NewValkeyDirectory(nil)} {
			if _, err := d.Lookup(ctx, o, "device"); !errors.Is(err, api.ErrForbidden) {
				t.Fatal(err)
			}
			if _, err := d.Replace(ctx, o, "device", Route{}, Route{}); !errors.Is(err, api.ErrForbidden) {
				t.Fatal(err)
			}
			if err := d.Remove(ctx, o, "device", Route{}); !errors.Is(err, api.ErrForbidden) {
				t.Fatal(err)
			}
		}
		var r Router
		if _, err := r.Dispatch(ctx, o, edge.Request{Owner: o}); !errors.Is(err, api.ErrForbidden) {
			t.Fatal(err)
		}
		if _, err := r.Local(ctx, Route{}, edge.Request{Owner: o}); !errors.Is(err, api.ErrForbidden) {
			t.Fatal(err)
		}
		if _, err := r.Attach(ctx, o, "device", "mount", "generation", nil); !errors.Is(err, api.ErrForbidden) {
			t.Fatal(err)
		}
	}
}

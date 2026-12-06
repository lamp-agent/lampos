package telemetry

import (
	"context"
	"errors"
	"testing"

	"github.com/lamp-agent/lampos/api/traffic"
)

func TestDrillAuditBindsOneSyntheticOwner(t *testing.T) {
	scoped := func(tenant, user string) context.Context {
		t.Helper()
		c, err := traffic.ForOwner(tenant, user)
		if err != nil {
			t.Fatal(err)
		}
		ctx, err := traffic.WithContext(t.Context(), c)
		if err != nil {
			t.Fatal(err)
		}
		return ctx
	}
	live := scoped("fixture", "member")
	for _, ctx := range []context.Context{nil, t.Context(), live} {
		if _, a, err := WithDrillAudit(ctx); !errors.Is(err, traffic.ErrChaosOnRealUserForbidden) || a != nil {
			t.Fatal("non-drill context opened a private audit")
		}
	}
	admitted, a, err := WithDrillAudit(scoped("drill_audit", "drill_first"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := a.Close(); err != nil {
			t.Error(err)
		}
	}()
	for _, ctx := range []context.Context{live, scoped("drill_audit", "drill_other"), scoped("drill_second", "drill_first")} {
		if privateDrillAudit(context.WithValue(ctx, drillAuditKey{}, a)) != nil {
			t.Fatal("accepted an audit belonging to a different owner")
		}
	}
	AuditPolicyBlock(admitted)
	if n, err := a.Inspect("policy_violation"); err != nil || n != 1 {
		t.Fatal(n, err)
	}
}

package tools

import (
	"context"
	"errors"
	"testing"

	"github.com/lamp-agent/lampos/api"
)

type effectFixture api.SideEffectClass

func (f effectFixture) SideEffect(context.Context, api.Scope, string) (api.SideEffectClass, error) {
	return api.SideEffectClass(f), nil
}

func TestRecoveryClassDefaultsToExternal(t *testing.T) {
	owner := api.Scope{TenantID: "test", UserID: "alice"}
	ctx := context.Background()
	if got, err := EffectOf(ctx, struct{}{}, owner, "send_mail"); err != nil || got != api.ExternalMutation {
		t.Fatalf("legacy registry classified as %q: %v", got, err)
	}
	if got, err := EffectOf(ctx, effectFixture("unknown"), owner, "send_mail"); !errors.Is(err, api.ErrInvalid) || got != api.ExternalMutation {
		t.Fatalf("invalid declaration classified as %q: %v", got, err)
	}
	for _, want := range []api.SideEffectClass{api.Idempotent, api.ReadOnly, api.ExternalMutation} {
		if got, err := EffectOf(ctx, effectFixture(want), owner, "declared"); err != nil || got != want {
			t.Fatalf("expected %s, got %s: %v", want, got, err)
		}
	}
}

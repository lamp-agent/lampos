package ownerkeys

import (
	"errors"
	"github.com/lamp-agent/lampos/api/traffic"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
)

func TestOwnerNamespacesAndFenceParsing(t *testing.T) {
	a := api.Scope{TenantID: "a/b", UserID: "c*[]?"}
	b := api.Scope{TenantID: "a", UserID: "b/c*[]?"}
	if Digest(a) == Digest(b) || strings.ContainsAny(CachePrefix(a), "*?[]") ||
		Window(a, "s") == Window(b, "s") || Window(a, "s") == Window(a, "t") ||
		Heartbeat(a, "s", "r", 3) == Heartbeat(a, "s", "r", 4) {
		t.Fatal("ambiguous storage namespace")
	}
	for _, k := range []string{Window(a, "s") + ":r1", Prewarm(a), MemoryRecall(a, "m"), WebSearch(a, "q"), Heartbeat(a, "s", "r", 3)} {
		if FenceForKey(k) != ErasureFence(a) || strings.HasPrefix(k, CachePrefix(b)) {
			t.Fatal("cache operation lost the owner fence")
		}
	}
	for _, key := range []string{"", CachePrefix(a), namespace + "a}:k", namespace + strings.Repeat("!", 64) + "}:k", ErasureFence(a)} {
		if FenceForKey(key) != "" {
			t.Fatal("invalid data key accepted for a fenced write")
		}
	}
}

func TestDrillOwnerNamespaces(t *testing.T) {
	for _, tenant := range []string{"drill_first", "app.drill_first"} {
		owner := api.Scope{TenantID: tenant, UserID: "drill_alice"}
		other := api.Scope{TenantID: "drill_second", UserID: owner.UserID}
		live := api.Scope{TenantID: "consumer", UserID: "alice"}
		comp, err := traffic.ForOwner(tenant, owner.UserID)
		if err != nil {
			t.Fatal(err)
		}
		ctx, err := traffic.WithContext(t.Context(), comp)
		if err != nil {
			t.Fatal(err)
		}
		for _, plane := range []func(api.Scope) string{Artifacts, Media, Sandboxes} {
			p := plane(owner)
			if !strings.HasPrefix(p, "quarantine-drill/drill_first/") || strings.HasPrefix(p, plane(other)) || strings.HasPrefix(p, plane(live)) {
				t.Fatal("ambiguous object root", p)
			}
		}
		for _, key := range []string{Window(owner, "s"), Heartbeat(owner, "s", "r", 1), Prewarm(owner), CallRoom(owner, "room"), MemoryRecall(owner, "hash"), WebSearch(owner, "hash")} {
			fence, err := RequestFence(ctx, key)
			if err != nil || fence != ErasureFence(owner) || !strings.HasPrefix(key, DrillCacheNamespace("drill_first")) || !strings.Contains(fence, "{"+Digest(owner)+"}") {
				t.Fatal("unfenced drill key", key, err)
			}
		}
		for _, foreign := range []api.Scope{other, live, {TenantID: tenant, UserID: "drill_bob"}} {
			if _, err := RequestFence(ctx, Window(foreign, "s")); !errors.Is(err, api.ErrForbidden) {
				t.Fatal("foreign read accepted", err)
			}
		}
	}
	for _, id := range []string{"drill_", "DRILL_X", "*", "drill_{}", "drill_a/../b", "drill_a:b"} {
		if DrillCacheNamespace(id) != "" {
			t.Fatal("unsafe drill label", id)
		}
	}
}

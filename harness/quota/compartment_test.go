package quota

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/redis/go-redis/v9"
)

func TestShadowQuotaCannotChargeLiveAccounts(t *testing.T) {
	t.Run("memory", func(t *testing.T) { checkShadowLedger(t, NewMemory()) })
	t.Run("valkey", func(t *testing.T) {
		addr := os.Getenv("LAMP_TEST_VALKEY_ADDR")
		if addr == "" {
			t.Skip("requires LAMP_TEST_VALKEY_ADDR")
		}
		client := redis.NewClient(&redis.Options{Addr: addr})
		t.Cleanup(func() { _ = client.Close() })
		checkShadowLedger(t, NewValkey(client))
	})
}

func checkShadowLedger(t *testing.T, ledger interface {
	Ledger
	MediaLedger
}) {
	t.Helper()
	now := time.Now()
	suffix := fmt.Sprint(now.UnixNano())
	live := Scope{Tenant: "app.orders" + suffix, App: "orders" + suffix, User: "alice", Agent: "assistant", Run: "same-run", CreatedAt: now}
	shadow := Scope{Tenant: "app.drill_orders" + suffix, App: "drill_orders" + suffix, User: "drill_alice", Agent: live.Agent, Run: live.Run, CreatedAt: now}
	comp, err := traffic.ForOwner(shadow.Tenant, shadow.User)
	if err != nil {
		t.Fatal(err)
	}
	ctx, err := traffic.WithContext(t.Context(), comp)
	if err != nil {
		t.Fatal(err)
	}
	l := Limits{MaxRunToolCalls: 1, MaxRunMediaUnits: 1}
	charge := Charge{Operation: "order", Tool: true}
	if _, err = ledger.Reserve(ctx, shadow, l, charge); err != nil {
		t.Fatal(err)
	}
	if err = ledger.ReserveMedia(ctx, shadow, l, "render", 1); err != nil {
		t.Fatal(err)
	}
	if _, err = ledger.Reserve(ctx, live, l, charge); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("wrong compartment: %v", err)
	}
	wrongApp := shadow
	wrongApp.App = live.App
	if err = ledger.ReserveMedia(ctx, wrongApp, l, "render", 1); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("live app charged: %v", err)
	}
	if _, err = ledger.Reserve(t.Context(), live, l, charge); err != nil {
		t.Fatal(err)
	}
	if err = ledger.ReserveMedia(t.Context(), live, l, "render", 1); err != nil {
		t.Fatal(err)
	}
	budget, err := mediaKeys(ctx, shadow, l, "render", 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{runKey(shadow), dayKey(shadow, 1), budget.dayKey(1), budget.run} {
		if !strings.HasPrefix(key, "lamp:drill:"+shadow.App+":") {
			t.Fatalf("unconfined key: %s", key)
		}
	}
}

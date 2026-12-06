package engine

import (
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/quota"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/harness/tools/media"
	"github.com/lamp-agent/lampos/providers"
	"github.com/redis/go-redis/v9"
)

func TestMediaRegistrationDoesNotRequireValkeyForUnmeteredText(t *testing.T) {
	client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1"})
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	h := DynamicHarness{cfg: Config{Quota: quota.NewValkey(client), Media: &media.Service{}}}
	s := harness.Session{Owner: api.Scope{TenantID: "tenant", UserID: "user"}}
	p := HarnessProfile{AgentID: "agent"}
	ctx, err := h.quotaContext(t.Context(), s, p, store.Run{ID: "run", CreatedAt: time.Now()}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = meter(ctx).model(ctx, providers.Loopback{}, &providers.ChatRequest{}); err != nil {
		t.Fatal("plain chat tried to reserve a disabled budget", err)
	}
	if _, _, err = MeteredEmbedding(providers.Loopback{}).Embed(ctx, []string{"history"}); err != nil {
		t.Fatal(err)
	}
	if err = chargeTool(ctx, "read"); err != nil {
		t.Fatal(err)
	}
	if err = ChargeMedia(ctx, "paid", 1); err == nil {
		t.Fatal("paid generation bypassed the unavailable ledger")
	}
	h.cfg.QuotaLimits = quota.Limits{MaxRunSteps: 4, MaxRunToolCalls: 1}
	ctx, err = h.quotaContext(t.Context(), s, p, store.Run{ID: "capped", CreatedAt: time.Now()}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = meter(ctx).model(ctx, providers.Loopback{}, &providers.ChatRequest{}); err == nil {
		t.Fatal("metered chat failed open")
	}
	if err = chargeTool(ctx, "read"); err == nil {
		t.Fatal("metered tool failed open")
	}
}

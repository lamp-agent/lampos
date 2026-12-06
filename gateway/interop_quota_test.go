package gateway

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/interop"
	"github.com/lamp-agent/lampos/harness/quota"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
)

func TestInteropQuotaUsesRuntimeScopeAndStrictestLimits(t *testing.T) {
	ctx := t.Context()
	const agent = "dot-default"
	snap := registry.Snapshot{Definition: registry.Definition{ID: agent}, Version: registry.Version{AgentID: agent, HarnessDefaults: registry.HarnessDefaults{DailyTokenQuota: 50, MaxRunTokens: 30}}}
	db := store.NewMemory()
	ledger := quota.NewMemory()
	s := &service{interopLedger: ledger, runs: db}
	s.config.Quota = quota.Limits{UserDailyTokens: 45, AppDailyTokens: 100, AgentDailyTokens: 100, MaxRunTokens: 50}
	owner := api.Scope{TenantID: "tenant", UserID: "user"}
	_, session, err := db.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	r, err := db.CreateRun(ctx, store.Run{Owner: owner, SessionID: session.ID, Input: json.RawMessage(`{"Text":"hello"}`), Overrides: json.RawMessage(`{"max_run_tokens":10}`)})
	if err != nil {
		t.Fatal(err)
	}
	c := interop.Caller{Owner: owner, AgentID: agent}
	for range 3 {
		if err := s.checkInteropQuota(ctx, c, snap, r.ID); err != nil {
			t.Fatal(err)
		}
	}
	account := quota.Scope{Tenant: owner.TenantID, User: owner.UserID, Agent: agent, Run: r.ID, CreatedAt: r.CreatedAt}
	if _, err := ledger.Reserve(ctx, account, s.config.Quota, quota.Charge{Operation: "turn", Prompt: 9, Output: 1}); err != nil {
		t.Fatal(err)
	}
	if err := s.checkInteropQuota(ctx, c, snap, r.ID); !errors.Is(err, api.ErrQuotaExceeded) {
		t.Fatalf("narrowed run budget %v", err)
	}
	if err := s.checkInteropQuota(ctx, c, snap, ""); err != nil {
		t.Fatal(err)
	}
	account.Run = "other"
	account.User = "peer"
	if _, err := ledger.Reserve(ctx, account, s.config.Quota, quota.Charge{Operation: "turn", Prompt: 39, Output: 1}); err != nil {
		t.Fatal(err)
	}
	if err := s.checkInteropQuota(ctx, c, snap, ""); !errors.Is(err, api.ErrQuotaExceeded) {
		t.Fatalf("Agent daily cap %v", err)
	}
	c.AgentID = "other"
	if err := s.checkInteropQuota(ctx, c, snap, ""); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("mismatched Agent %v", err)
	}
}

func TestInteropQuotaMirrorsAppHumanAttribution(t *testing.T) {
	ctx := t.Context()
	const agent = "dot-default"
	snap := registry.Snapshot{Definition: registry.Definition{ID: agent}, Version: registry.Version{AgentID: agent}}
	ledger := quota.NewMemory()
	s := &service{interopLedger: ledger, tenantApps: &tenantAppRegistry{apps: map[string]tenantApp{"demo": {appPolicy: appPolicy{ID: "demo", Daily: 20}, settings: TenantAppConfig{Status: "ACTIVE"}}}}}
	s.config.Quota = quota.Limits{AppDailyTokens: 100, UserDailyTokens: 10}
	c := interop.Caller{Owner: api.Scope{TenantID: "app.demo", UserID: "room-owner"}, AgentID: agent, AppID: "demo", ActorID: "human", ActorType: "HUMAN"}
	for _, actor := range []string{"human", "other"} {
		c.ActorID = actor
		if err := s.checkInteropQuota(ctx, c, snap, ""); err != nil {
			t.Fatal(err)
		}
		account := quota.Scope{Tenant: "app.demo", App: "demo", User: actor, Agent: agent, Run: actor, CreatedAt: time.Now()}
		if _, err := ledger.Reserve(ctx, account, s.config.Quota, quota.Charge{Operation: "turn", Prompt: 9, Output: 1}); err != nil {
			t.Fatal(err)
		}
		if err := s.checkInteropQuota(ctx, c, snap, ""); !errors.Is(err, api.ErrQuotaExceeded) {
			t.Fatalf("actor=%s err=%v", actor, err)
		}
	}
	c.ActorType = "AGENT"
	if err := s.checkInteropQuota(ctx, c, snap, ""); !errors.Is(err, api.ErrQuotaExceeded) {
		t.Fatalf("tenant app quota %v", err)
	}
}

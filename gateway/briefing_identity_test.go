package gateway

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/store"
)

// A previous claim, app key or valid room grant cannot carry authority over
// an application revocation, a reviewer change or a downgraded scheduler.
func TestBriefingRechecksApplication(t *testing.T) {
	f := newIdentityFixture(t)
	owner := api.Scope{TenantID: "app.orders", UserID: "buyer"}
	actor := api.Participant{ActorID: "subscriber", ActorType: "HUMAN", DisplayName: "Alice"}
	ctx := api.WithInitiatingParticipant(t.Context(), actor)
	msg := store.ExternalMessage{Owner: owner, AgentID: api.DefaultAgentID, AppID: "orders", ExternalMessageID: "seed", ExternalSessionKey: "order", Topology: "DIRECT", Participant: actor, UpsertSession: true, DeliveryMode: store.IngestOnly, Text: "Order updates"}
	receipt, err := f.repo.Ingress(ctx, msg)
	if err != nil {
		t.Fatal(err)
	}
	room, err := f.repo.Get(ctx, owner, receipt.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	cfg := tenantApp{appPolicy: appPolicy{ID: "orders", Allowed: []string{room.AgentID}, Managed: true}, settings: TenantAppConfig{Status: "ACTIVE"}}
	apps := map[string]tenantApp{"orders": cfg}
	f.service.tenantApps = &tenantAppRegistry{apps: apps}
	in := engine.RunInput{AnalysisOnly: true, Participant: &actor}
	input, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	queued, err := f.repo.CreateRun(ctx, store.Run{ID: newUUID(), Owner: owner, SessionID: room.ID, Origin: store.OriginProactiveEventBatch, Input: input})
	if err != nil {
		t.Fatal(err)
	}
	claimRun := func(worker string) store.Run {
		t.Helper()
		run, err := f.repo.ClaimRun(ctx, worker, time.Minute)
		if err != nil || run == nil || run.ID != queued.ID {
			t.Fatalf("claim %s failed: %v", worker, err)
		}
		return *run
	}
	r := claimRun("first")
	p := engine.HarnessProfile{AgentID: room.AgentID, AgentVersion: room.AgentVersion}
	_, stop, err := f.hooks.BindRun(ctx, r, p)
	if err != nil {
		t.Fatal(err)
	}
	stop()
	if err := f.repo.ReleaseRunLease(ctx, r); err != nil {
		t.Fatal(err)
	}
	r = claimRun("successor")
	for _, what := range []string{"disabled", "agent-removed", "lost-analysis", "wrong-actor", "tool", "operator-replacement"} {
		t.Run(what, func(t *testing.T) {
			app, claim, profile := cfg, r, p
			switch what {
			case "disabled":
				app.settings.Status = "DISABLED"
			case "agent-removed":
				app.Allowed = nil
			case "lost-analysis":
				claim.Input = json.RawMessage(`{}`)
			case "wrong-actor":
				claim.Input = json.RawMessage(`{"analysis_only":true,"participant":{"actor_type":"HUMAN","actor_id":"bob"}}`)
			case "tool":
				profile.ToolNames = []string{"current_time"}
			case "operator-replacement":
				app.Managed = false
			}
			apps["orders"] = app
			_, clean, err := f.hooks.BindRun(ctx, claim, profile)
			if clean != nil {
				clean()
			}
			if !errors.Is(err, api.ErrForbidden) {
				t.Fatalf("expected revoked grant, got %v", err)
			}
		})
	}
}

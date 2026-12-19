package gateway

import (
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/pulse"
	"github.com/lamp-agent/lampos/gateway/authn"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/lifecycle"
	"github.com/lamp-agent/lampos/scheduler"
)

func TestPersonalPulseRechecksMembershipOnTakeover(t *testing.T) {
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN for the Pulse membership integration test")
	}
	ctx := t.Context()
	db, err := sql.Open("postgres", agentFixturePostgres(t, dsn))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := lifecycle.CheckSchema(ctx, db, "postgres"); err != nil {
		t.Fatal(err)
	}
	pg := store.NewPostgres(db)
	_, session, err := pg.EnsureDot(ctx, studioOwner)
	if err != nil {
		t.Fatal(err)
	}
	keys, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	s := &service{roles: Roles{Gateway: true, Harness: true}, db: db, access: studioAccess(),
		repo: pg, runs: pg, agents: pg.AgentRegistry(), runtimeAuthority: keys[identity.Runtime],
		pulse: &scheduler.Store{DB: db}, config: Config{Storage: StorageConfig{Driver: "postgres"},
			OrganizationRBAC: OrganizationRBACConfig{Enabled: true}}}
	gateway := s.handler(func() bool { return true })
	cfg := engine.Config{Store: pg, Agents: s.agents, Primary: engine.DefaultPrimaryProfile(), Worker: engine.DefaultWorkerProfile()}
	s.configureRunIdentity(&cfg)
	profile := engine.HarnessProfile{AgentID: session.AgentID, AgentVersion: session.AgentVersion}

	// A tenant without an organization retains its ordinary personal API.
	const path = agentAPIPrefix + "/triggers"
	spec := pulse.Spec{SessionID: session.ID, AgentID: session.AgentID, Kind: pulse.EventStream,
		Instruction: "Summarize the update", MaxBatchSize: 1}
	trigger := studioJSON[pulse.Trigger](t, studioRequest(t, gateway, "POST", path, "owner", spec, 201))
	admin := api.Scope{TenantID: studioOwner.TenantID, UserID: "admin"}
	orgs := s.organizations()
	orgs.Config.Bootstrap = []OrganizationBootstrap{{TenantID: admin.TenantID, UserID: admin.UserID}}
	if _, err := orgs.Local(ctx, authn.OrganizationRequest{Owner: admin, Action: "create", ID: admin.TenantID, Name: "Pulse fixture"}); err != nil {
		t.Fatal(err)
	}
	setRole := func(role string) {
		t.Helper()
		if _, err := orgs.Local(ctx, authn.OrganizationRequest{Owner: admin, Action: "put", ID: admin.TenantID, UserID: studioOwner.UserID, Role: role}); err != nil {
			t.Fatal(err)
		}
	}
	setRole("member")
	eventPath := path + "/" + trigger.ID + "/events"
	event := pulse.Event{ExternalEventID: "update", Payload: json.RawMessage(`{"status":"new"}`)}
	studioRequest(t, gateway, "POST", eventPath, "owner", event, 202)
	if stats, err := (scheduler.Pulse{DB: db}).Tick(ctx); err != nil || stats.Fired != 1 {
		t.Fatalf("expected one scheduled run: %+v %v", stats, err)
	}
	claim := func(worker string) store.Run {
		t.Helper()
		run, err := pg.ClaimRun(ctx, worker, time.Minute)
		if err != nil || run == nil || run.Origin != store.OriginProactiveEventBatch {
			t.Fatalf("claim %s: %v", worker, err)
		}
		return *run
	}
	first := claim("first")
	_, stop, err := cfg.BindRun(ctx, first, profile)
	if err != nil {
		t.Fatal(err)
	}
	stop()
	if err := pg.ReleaseRunLease(ctx, first); err != nil {
		t.Fatal(err)
	}

	setRole("viewer")
	studioRequest(t, gateway, "GET", path, "owner", nil, 200)
	studioRequest(t, gateway, "POST", eventPath, "owner", event, 403)
	second := claim("second")
	if first.ID != second.ID || second.LeaseEpoch <= first.LeaseEpoch {
		t.Fatal("expected takeover of the same scheduled run")
	}
	if _, stop, err := cfg.BindRun(ctx, second, profile); !errors.Is(err, api.ErrForbidden) {
		if stop != nil {
			stop()
		}
		t.Fatalf("expected member check before resumed execution, got %v", err)
	}
}

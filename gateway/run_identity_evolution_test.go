package gateway

import (
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
)

func TestPostgresCanaryChildPassportAndRollback(t *testing.T) {
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN for the session assignment and passport integration test")
	}
	db, err := sql.Open("postgres", agentFixturePostgres(t, dsn))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx := t.Context()
	repo := store.NewPostgres(db)
	agents := repo.AgentRegistry()
	owner := api.Scope{TenantID: "canary-tenant", UserID: "reader"}
	if _, _, err = repo.EnsureDot(ctx, owner); err != nil {
		t.Fatal(err)
	}
	const agent = "reviewer"
	v := registry.Version{SystemPrompt: "Review the work.", SandboxPolicy: registry.NoSandbox, ToolPolicy: registry.ToolPolicy{AllowedTools: []string{"spawn_subagent", "read_artifact"}}}
	if _, err = agents.Create(ctx, owner, registry.Definition{ID: agent, Visibility: registry.Private, Archetype: registry.Companion}, v); err != nil {
		t.Fatal(err)
	}
	if _, err = agents.Install(ctx, owner, agent, registry.InstallOptions{}); err != nil {
		t.Fatal(err)
	}
	parent, err := repo.OpenAgentSession(ctx, owner, agent, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, `UPDATE agent_definitions SET evolution_policy='{"enabled":true,"mode":"AUTO_CANARY","canary_traffic_pct":20}' WHERE id=$1`, agent); err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, `INSERT INTO agent_versions SELECT (jsonb_populate_record(v,'{"version":2,"parent_version":1,"system_prompt":"Review using the rubric.","lifecycle_state":"CANARY"}')).* FROM agent_versions v WHERE agent_id=$1 AND version=1`, agent); err != nil {
		t.Fatal(err)
	}
	keys, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	s := service{repo: repo, runs: repo, agents: agents, runtimeAuthority: keys[identity.Runtime]}
	cfg := engine.Config{Store: repo, Agents: agents, Primary: engine.DefaultPrimaryProfile(), Worker: engine.DefaultWorkerProfile()}
	s.configureRunIdentity(&cfg)
	p, err := cfg.ResolveExecutionSpec(ctx, parent, engine.RunOverrides{})
	if err != nil || p.AgentVersion != 1 {
		t.Fatalf("existing parent lost baseline pin: %v, %v", p.AgentVersion, err)
	}
	e, err := repo.AppendEvent(ctx, harness.SessionEvent{ID: newUUID(), Owner: owner, DotID: parent.DotID, SessionID: parent.ID, Role: api.User, Modality: api.Text, Text: "Review."}, 0)
	if err != nil {
		t.Fatal(err)
	}
	parent.LastSeq = e.Seq
	childID := newUUID()
	for registry.CanaryBucket(owner.UserID, childID) >= 20 {
		childID = newUUID()
	}
	child, err := harness.Spawn(parent, e, childID)
	if err != nil {
		t.Fatal(err)
	}
	limits := engine.RunOverrides{ToolNames: []string{"read_artifact"}}
	candidate, err := cfg.ResolveNewExecutionSpec(ctx, child, limits)
	if err != nil || candidate.AgentVersion != 2 {
		t.Fatalf("child did not route to canary: %v, %v", candidate.AgentVersion, err)
	}
	child.AgentVersion = candidate.AgentVersion
	grant, err := cfg.ChildGrant(ctx, parent, child, candidate)
	if err != nil {
		t.Fatal(err)
	}
	input, err := json.Marshal(engine.RunInput{Text: "Review.", ParentGrant: grant})
	if err != nil {
		t.Fatal(err)
	}
	r, err := repo.CreateChildRun(ctx, child, store.Run{Owner: owner, SessionID: child.ID, Input: input})
	if err != nil {
		t.Fatal(err)
	}
	claimed, err := repo.ClaimRun(ctx, "canary-worker", time.Minute)
	if err != nil || claimed == nil || claimed.ID != r.ID {
		t.Fatal("claim canary child", err)
	}
	bound, stop, err := cfg.BindRun(ctx, *claimed, candidate)
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	token, _, err := identity.PassportFromContext(bound)
	if err != nil {
		t.Fatal(err)
	}
	c, err := keys[identity.Computerd].VerifyPassport(token, owner, child.ID, "tool:read_artifact")
	if err != nil || c.AgentVersion != 2 || c.Act.Act.AgentVersion != 1 {
		t.Fatal("passport lost the assigned source or child revision", err)
	}
	if _, err = db.ExecContext(ctx, `UPDATE agent_versions SET lifecycle_state='ARCHIVED',rolled_back=true WHERE agent_id=$1 AND version=2`, agent); err != nil {
		t.Fatal(err)
	}
	if err = s.checkLease(ctx, owner, *c.Act); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("rolled-back passport still accepted", err)
	}
	baseline, err := cfg.ResolveExecutionSpec(ctx, child, limits)
	if err != nil || baseline.AgentVersion != 1 {
		t.Fatalf("child did not recover baseline: %d, %v", baseline.AgentVersion, err)
	}
	if _, err = cfg.RefreshChildGrant(ctx, child, candidate, grant); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("refreshed a superseded child assignment", err)
	}
	refreshed, err := cfg.RefreshChildGrant(ctx, child, baseline, grant)
	if err != nil {
		t.Fatal(err)
	}
	parentClaim, err := identity.RestoreParentGrant(refreshed, owner, parent.DotID, parent.ID)
	if err != nil {
		t.Fatal(err)
	}
	spec := identity.DelegationSpec{AgentID: agent, AgentVersion: 1, DotID: child.DotID, ParentSessionID: parent.ID, SessionID: child.ID, RunID: claimed.ID, LeaseEpoch: claimed.LeaseEpoch, Scopes: []string{"tool:read_artifact"}}
	if _, _, err = keys[identity.Runtime].MintAgentPassport(ctx, parentClaim, spec, s.checkLease); err != nil {
		t.Fatal("could not sign a fresh baseline passport", err)
	}
}

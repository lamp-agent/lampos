package engine

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

func TestPlatformHandoffMountsOnlyExactTypedChannels(t *testing.T) {
	ctx := t.Context()
	f := newAgentSpecFixture(t, nil)
	const research = "sys.deep-researcher"
	const travel = "sys.travel-planner"
	refs := []string{research + "@v1", travel + "@stable"}
	if _, err := f.agents.Publish(ctx, f.a.Owner, f.a.AgentID, registry.Version{SystemPrompt: "Route research and travel requests.", HandoffAgentIDs: refs}); err != nil {
		t.Fatal(err)
	}
	p, err := f.h.ResolveExecutionSpec(ctx, f.a, RunOverrides{})
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range []string{"spawn_subagent", "spawn_swarm", "get_task_status", "read_artifact"} {
		if !p.grants(n) {
			t.Fatalf("missing mount %q", n)
		}
	}
	if !p.implicitSpawn || !p.implicitSwarm || p.grants("web_search") {
		t.Fatal("implicit routing gained unrelated capabilities")
	}
	defs := []providers.ToolDefinition{{Name: "spawn_subagent", Parameters: spawnDefinition()}, swarmDefinition(4, refs)}
	if err = f.h.mountDelegationSchemas(ctx, f.a.Owner, p, defs); err != nil {
		t.Fatal(err)
	}
	for _, def := range defs {
		for _, tc := range []struct {
			ref, input string
			ok         bool
		}{
			{research + "@v1", `{"task":"source this"}`, true},
			{research, `{"task":"source this"}`, false},
			{travel, `{"task":"plan","constraints":{"max_budget_cents":100}}`, true},
			{travel + "@stable", `{"task":"plan","constraints":{"max_budget_cents":100}}`, true},
			{travel + "@v1", `{"task":"plan","constraints":{"max_budget_cents":100}}`, false},
			{travel, `{"task":"plan"}`, false},
			{"sys.data-analyst", `{"task":"unexpected"}`, false},
		} {
			body := fmt.Sprintf(`{"target_agent_id":%q,"input":%s}`, tc.ref, tc.input)
			if def.Name == "spawn_swarm" {
				body = fmt.Sprintf(`{"tasks":[{"task_key":"one","max_tokens":100,"target_agent_id":%q,"input":%s}],"join_policy":"ALL","timeout_sec":60}`, tc.ref, tc.input)
			}
			err = f.h.schemas.validate(def, []byte(body))
			if (err == nil) != tc.ok {
				t.Errorf("%s %s: %v", def.Name, body, err)
			}
		}
	}
	child := harness.Session{ID: uuid(), Owner: f.a.Owner, DotID: f.a.DotID, ParentSessionID: f.a.ID, Kind: harness.Task}
	for _, ref := range []string{"", research, travel + "@v1", "agent-b"} {
		if _, err := f.h.delegationToolTarget(ctx, &child, p, ref, "spawn_subagent", true); !errors.Is(err, api.ErrUnauthorizedForAgent) {
			t.Fatalf("granted %q: %v", ref, err)
		}
	}
	target, err := f.h.delegationToolTarget(ctx, &child, p, research+"@v1", "spawn_subagent", true)
	if err != nil || child.AgentID != research || child.AgentVersion != 1 || child.SpecialistVersion != 1 || target.DelegationContract == nil {
		t.Fatalf("pin: %+v %v", child, err)
	}
	target, err = f.h.delegationToolTarget(ctx, &child, p, travel, "spawn_subagent", true)
	if err != nil || child.AgentID != travel || child.SpecialistVersion != 0 || target.DelegationContract == nil {
		t.Fatalf("stable: %+v %v", child, err)
	}
	f.h.cfg.Primary.AgentCeiling = &RunOverrides{ToolNames: []string{"read_artifact"}}
	limited, err := f.h.ResolveExecutionSpec(ctx, f.a, RunOverrides{})
	if err != nil || limited.grants("spawn_subagent") || limited.grants("spawn_swarm") {
		t.Fatalf("operator ceiling: %+v %v", limited.ToolNames, err)
	}
}

func TestPlatformDelegationBindsOnlyValidatedParentArtifacts(t *testing.T) {
	ctx := t.Context()
	f := newAgentSpecFixture(t, nil)
	db := artifacts.NewMemoryWithSessions(f.db)
	f.h.cfg.Artifacts = db
	ref, err := db.Put(ctx, f.a.Owner, f.a.ID, "text/plain", []byte("visible evidence"))
	if err != nil {
		t.Fatal(err)
	}
	other, err := db.Put(ctx, f.b.Owner, f.b.ID, "text/plain", []byte("same owner, another session"))
	if err != nil {
		t.Fatal(err)
	}
	snap, err := f.agents.Resolve(ctx, f.a.Owner, "sys.deep-researcher", 0)
	if err != nil {
		t.Fatal(err)
	}
	target := HarnessProfile{AgentID: snap.Definition.ID, DelegationContract: snap.Version.DelegationContract, ToolNames: []string{"read_artifact"}}
	caller := HarnessProfile{ToolNames: []string{"read_artifact"}}
	req := func(id string) SpawnRequest {
		return SpawnRequest{Input: json.RawMessage(fmt.Sprintf(`{"task":"review primary evidence","artifact_ids":[%q]}`, id))}
	}
	denied := req(other.ID)
	if err = f.h.prepareDelegation(ctx, f.a, caller, target, &denied); err == nil {
		t.Fatal("accepted a sibling session artifact")
	}
	limited := req(ref.ID)
	limited.Overrides.ToolNames = []string{}
	if err = f.h.prepareDelegation(ctx, f.a, caller, target, &limited); !errors.Is(err, api.ErrUnauthorizedForAgent) {
		t.Fatalf("ignored caller read restriction: %v", err)
	}
	good := req(ref.ID)
	if err = f.h.prepareDelegation(ctx, f.a, caller, target, &good); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(good.artifactIDs, []string{ref.ID}) || !json.Valid([]byte(good.Task)) {
		t.Fatal("invalid persisted child input")
	}
	child := harness.Session{ID: uuid(), Owner: f.a.Owner, ParentSessionID: f.a.ID, AgentID: target.AgentID}
	run, err := f.h.delegatedRun(ctx, f.a, child, good, target, store.Run{}, "")
	if err != nil {
		t.Fatal(err)
	}
	var receipt RunInput
	if err = json.Unmarshal(run.Input, &receipt); err != nil || !slices.Equal(receipt.DelegationArtifacts, good.artifactIDs) {
		t.Fatalf("lost receipt: %v", err)
	}
	active := withSpecialistArtifacts(ctx, child, receipt.DelegationArtifacts)
	if specialistArtifactSession(active, child, ref.ID) != f.a.ID || specialistArtifactSession(active, child, other.ID) != child.ID {
		t.Fatal("incorrect artifact scope")
	}
	page, err := f.h.readArtifact(active, child, fmt.Sprintf(`{"uri":%q}`, ref.URI))
	if err != nil || !strings.Contains(string(page), "visible evidence") {
		t.Fatalf("read delegated artifact: %s %v", page, err)
	}
	if _, err = f.h.readArtifact(active, child, fmt.Sprintf(`{"uri":%q}`, other.URI)); err == nil {
		t.Fatal("read unrelated artifact")
	}
	child.Owner.UserID += "other"
	if specialistArtifactSession(active, child, ref.ID) != child.ID {
		t.Fatal("reused grant across principals")
	}
}

func TestPlatformDelegationIFCCeilingSurvivesSerialization(t *testing.T) {
	target := DefaultWorkerProfile()
	target.AgentID = "sys.deep-researcher"
	target.IFCPolicy = api.IFCAuditOnly
	target.AllowedEgressDomains = []string{"docs.example", "other.example"}
	parent := DefaultPrimaryProfile()
	parent.IFCPolicy = api.IFCStrictHITL
	parent.BlockUnaligned = true
	parent.AllowedEgressDomains = []string{"docs.example"}
	limits, err := delegatedOverrides(target, parent, target.AgentID, RunOverrides{})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(limits)
	if err != nil {
		t.Fatal(err)
	}
	var saved RunOverrides
	if err = json.Unmarshal(raw, &saved); err != nil {
		t.Fatal(err)
	}
	p, err := ResolveProfile(target, saved)
	if err != nil || p.IFCPolicy != parent.IFCPolicy || !p.BlockUnaligned || !slices.Equal(p.AllowedEgressDomains, parent.AllowedEgressDomains) {
		t.Fatalf("lost original IFC ceiling: %+v %v", p, err)
	}
	target.AllowedEgressDomains = []string{"other.example"}
	p, err = ResolveProfile(target, saved)
	if err != nil || len(p.AllowedEgressDomains) != 0 {
		t.Fatalf("reactivated revoked domain: %v %v", p.AllowedEgressDomains, err)
	}
}

func TestPlatformDelegatedSessionRechecksSourceAndPublishedGrant(t *testing.T) {
	ctx := t.Context()
	f := newAgentSpecFixture(t, nil)
	const ref = "sys.cross-verifier@v1"
	v := registry.Version{SystemPrompt: "Coordinate an audit.", HandoffAgentIDs: []string{ref}, IFCPolicy: api.IFCStrictHITL}
	if _, err := f.agents.Publish(ctx, f.a.Owner, f.a.AgentID, v); err != nil {
		t.Fatal(err)
	}
	parent, err := f.db.Get(ctx, f.a.Owner, f.a.ID)
	if err != nil {
		t.Fatal(err)
	}
	e, err := f.db.AppendEvent(ctx, harness.SessionEvent{ID: uuid(), Owner: parent.Owner, DotID: parent.DotID, SessionID: parent.ID, Role: api.User, Modality: api.Text, Seq: parent.LastSeq + 1, Text: "Check the ticket prices."}, parent.LastSeq)
	if err != nil {
		t.Fatal(err)
	}
	parent.LastSeq = e.Seq
	child, err := harness.Spawn(parent, e, uuid())
	if err != nil {
		t.Fatal(err)
	}
	child.AgentID, child.AgentVersion, child.SpecialistVersion, child.DelegationCeiling = "sys.cross-verifier", 1, 1, "{}"
	proposed, err := f.h.cfg.ResolveNewExecutionSpec(ctx, child, RunOverrides{})
	if err != nil || proposed.AgentID != child.AgentID {
		t.Fatalf("prospective profile: %v", err)
	}
	forged := child
	forged.SpawnedFromEventID = uuid()
	if _, err = f.h.cfg.ResolveNewExecutionSpec(ctx, forged, RunOverrides{}); !errors.Is(err, api.ErrUnauthorizedForAgent) {
		t.Fatalf("accepted unrelated source: %v", err)
	}
	if _, err = f.h.ResolveExecutionSpec(ctx, child, RunOverrides{}); err == nil {
		t.Fatal("accepted uncommitted child")
	}
	if err = f.db.CreateTask(ctx, child); err != nil {
		t.Fatal(err)
	}
	p, err := f.h.ResolveExecutionSpec(ctx, child, RunOverrides{})
	if err != nil {
		t.Fatal(err)
	}
	if p.IFCPolicy != api.IFCStrictHITL {
		t.Fatalf("weakened IFC: %s", p.IFCPolicy)
	}
	if err = f.h.checkAgentRevision(ctx, child, p); err != nil {
		t.Fatal(err)
	}
	v.SystemPrompt = "Coordinate a new audit."
	if _, err = f.agents.Publish(ctx, parent.Owner, parent.AgentID, v); err != nil {
		t.Fatal(err)
	}
	if err = f.h.checkAgentRevision(ctx, child, p); !errors.Is(err, api.ErrUnauthorizedForAgent) {
		t.Fatalf("stale source authority: %v", err)
	}
	if _, err = f.h.ResolveExecutionSpec(ctx, child, RunOverrides{}); err != nil {
		t.Fatalf("fresh source authority: %v", err)
	}
	v.HandoffAgentIDs = nil
	if _, err = f.agents.Publish(ctx, parent.Owner, parent.AgentID, v); err != nil {
		t.Fatal(err)
	}
	if _, err = f.h.ResolveExecutionSpec(ctx, child, RunOverrides{}); !errors.Is(err, api.ErrUnauthorizedForAgent) {
		t.Fatalf("revoked handoff: %v", err)
	}
}

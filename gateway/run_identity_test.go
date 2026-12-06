package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/api/skillbundle"
	host "github.com/lamp-agent/lampos/computer/hands"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/engine"
	agentregistry "github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/skills"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
)

type identityFixture struct {
	service *service
	keys    map[string]*identity.Authority
	repo    *store.Memory
	hooks   engine.Config
	root    harness.Session
	dot     harness.Dot
}

func TestEdgeRunScopesMatchCurrentHybridLane(t *testing.T) {
	profile := engine.HarnessProfile{ComputerAccess: true, SandboxPolicy: api.AgentSandboxHybridEdge, ToolNames: []string{"edge_read_file", "edge_list_files", "computer_exec", "computer_install", "computer_browser_snapshot", "expose_port", "edge_forward"}}
	want := []string{"computer:personal:browser", "edge:workspace:list", "edge:workspace:read", "tool:computer_browser_snapshot", "tool:edge_list_files", "tool:edge_read_file"}
	if got := runScopes(profile); !slices.Equal(got, want) {
		t.Fatalf("hybrid scopes %v", got)
	}
	profile.SandboxPolicy = api.AgentSandboxClientEdge
	if got := runScopes(profile); !slices.Equal(got, []string{"edge:workspace:list", "edge:workspace:read", "tool:edge_list_files", "tool:edge_read_file"}) {
		t.Fatalf("client scopes %v", got)
	}
	profile.ComputerAccess = false
	if got := runScopes(profile); len(got) != 0 {
		t.Fatalf("deployment-disabled computer: %v", got)
	}
}

type testEdgeBinding struct {
	edge.Registry
	target edge.Target
}

func (b *testEdgeBinding) Binding(context.Context, api.Scope, string) (edge.Target, error) {
	return b.target, nil
}

func TestEdgePassportRequiresAdmittedRunAndImmutableTarget(t *testing.T) {
	for _, attached := range []bool{false, true} {
		ctx := t.Context()
		f := newIdentityFixture(t)
		owner := f.root.Owner
		const id = "edge-reader"
		v := agentregistry.Version{SystemPrompt: "Read the authorized workspace.", SandboxPolicy: api.AgentSandboxClientEdge, ToolPolicy: agentregistry.ToolPolicy{AllowedTools: []string{"edge_read_file"}}}
		agents := f.repo.AgentRegistry()
		if _, err := agents.Create(ctx, owner, agentregistry.Definition{ID: id}, v); err != nil {
			t.Fatal(err)
		}
		if _, err := agents.Install(ctx, owner, id, agentregistry.InstallOptions{}); err != nil {
			t.Fatal(err)
		}
		session, err := f.repo.OpenAgentSession(ctx, owner, id, "workspace")
		if err != nil {
			t.Fatal(err)
		}
		target := edge.Target{DeviceID: "device", MountID: "mount"}
		reg := &testEdgeBinding{target: target}
		f.service.edgeRegistry = reg
		f.service.config.Edge.Enabled = true
		f.service.configureRunIdentity(&f.hooks)
		input := json.RawMessage(`{"Text":"read"}`)
		if attached {
			input = json.RawMessage(`{"Text":"read","edge_workspace":{"target_edge_device_id":"device","target_mount_id":"mount","agent_id":"edge-reader","agent_version":1}}`)
		}
		if _, err = f.repo.CreateRun(ctx, store.Run{Owner: owner, SessionID: session.ID, Input: input}); err != nil {
			t.Fatal(err)
		}
		run, err := f.repo.ClaimRun(ctx, "worker", time.Minute)
		if err != nil || run == nil {
			t.Fatal("lease", err)
		}
		p, err := f.hooks.ResolveExecutionSpec(ctx, session, engine.RunOverrides{})
		if err != nil {
			t.Fatal(err)
		}
		bound, claims := f.bind(t, *run, p)
		if claims.Allows("edge:workspace:read") != attached || claims.Allows("edge:workspace:list") {
			t.Fatal("incorrect edge passport scopes")
		}
		request := edge.Request{Owner: owner, DeviceID: target.DeviceID, MountID: target.MountID, SessionID: session.ID, RunID: run.ID, AgentID: id, AgentVersion: p.AgentVersion, LeaseEpoch: run.LeaseEpoch, ToolCallID: "read", Operation: edge.Read, Path: "file.txt"}
		passport, err := identity.EdgePassportFromContext(bound, request)
		if !attached {
			if err == nil || passport != "" {
				t.Fatal("unattached run minted a passport")
			}
			continue
		}
		if err != nil || passport == "" {
			t.Fatal("attached run could not mint passport", err)
		}
		restricted, stop, err := f.hooks.BindRun(withUntrustedInterop(ctx), *run, p)
		if err != nil {
			t.Fatal(err)
		}
		defer stop()
		if pass, err := identity.EdgePassportFromContext(restricted, request); err == nil || pass != "" {
			t.Fatal("external reply retained paired workspace access")
		}
		request.MountID = "other"
		reg.target.MountID = "other"
		if _, err = f.hooks.EdgeDispatch(bound, owner, request); !errors.Is(err, api.ErrForbidden) {
			t.Fatal("new target reused an old admission", err)
		}
	}
}

func newIdentityFixture(t *testing.T) *identityFixture {
	t.Helper()
	// These in-process services share a single advancing test clock. A host
	// wall-clock correction must not simulate issuer skew during a live RPC.
	// The identity package exercises clock skew and expiry separately.
	anchor := time.Now()
	keys, err := identity.NewDevelopmentAuthoritiesWithClock(func() time.Time { return anchor.Add(time.Since(anchor)) })
	if err != nil {
		t.Fatal(err)
	}
	repo := store.NewMemory()
	dot, primary, err := repo.EnsureDot(context.Background(), api.Scope{TenantID: "tenant", UserID: "alice"})
	if err != nil {
		t.Fatal(err)
	}
	s := &service{agents: repo.AgentRegistry(), repo: repo, runs: repo, roles: Roles{Harness: true}, runtimeAuthority: keys[identity.Runtime]}
	skillset, err := skills.NewMemory(agentregistry.BuiltinSkillPackages(), nil)
	if err != nil {
		t.Fatal(err)
	}
	cfg := engine.Config{Agents: s.agents, Skills: skillset, Primary: engine.DefaultPrimaryProfile(), Worker: engine.DefaultWorkerProfile()}
	cfg.Primary.AgentID, cfg.Primary.AgentVersion = api.DefaultAgentID, 1
	cfg.Primary.ToolNames = []string{"spawn_subagent", "search_memory", "get_task_status"}
	cfg.Primary.ComputerAccess = false
	cfg.Primary.SandboxPolicy = agentregistry.NoSandbox
	s.configureRunIdentity(&cfg)
	return &identityFixture{s, keys, repo, cfg, primary, dot}
}

func (f *identityFixture) claim(t *testing.T, ctx context.Context, session harness.Session, grant json.RawMessage) store.Run {
	t.Helper()
	input, err := json.Marshal(engine.RunInput{Text: "fixture", ParentGrant: grant})
	if err != nil {
		t.Fatal(err)
	}
	r := store.Run{Owner: session.Owner, SessionID: session.ID, Input: input}
	if session.ParentSessionID != "" {
		r, err = f.repo.CreateChildRun(ctx, session, r)
	} else {
		r, err = f.repo.CreateRun(ctx, r)
	}
	if err != nil {
		t.Fatal(err)
	}
	claim, err := f.repo.ClaimRun(ctx, "replica", time.Minute)
	if err != nil || claim == nil || claim.ID != r.ID {
		t.Fatalf("unexpected claim for %s: %v", r.ID, err)
	}
	return *claim
}

func (f *identityFixture) bind(t *testing.T, r store.Run, p engine.HarnessProfile) (context.Context, identity.Claims) {
	t.Helper()
	ctx, stop, err := f.hooks.BindRun(context.Background(), r, p)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(stop)
	token, id, err := identity.PassportFromContext(ctx)
	if err != nil || id != r.SessionID {
		t.Fatalf("passport session %s: %v", id, err)
	}
	c, err := f.keys[identity.Computerd].VerifyPassport(token, r.Owner, id, "")
	if err != nil || c.Act == nil || c.Owner() != r.Owner || c.Act.RunID != r.ID || c.Act.LeaseEpoch != r.LeaseEpoch || c.Act.DotID != r.DotID {
		t.Fatalf("unexpected claims for run %s: %v", r.ID, err)
	}
	return ctx, c
}

func TestSignedRunRequiresRegistryEvenForDefaultAgent(t *testing.T) {
	f := newIdentityFixture(t)
	r := f.claim(t, t.Context(), f.root, nil)
	f.hooks.Agents = nil
	f.service.configureRunIdentity(&f.hooks)
	if _, _, err := f.hooks.BindRun(t.Context(), r, f.hooks.Primary); !errors.Is(err, api.ErrUnauthorizedForAgent) {
		t.Fatal("missing registry allowed a default passport", err)
	}
}

func TestSignedRunBindsOnlyTheMountedBundleAndExecutionLane(t *testing.T) {
	for agent, lane := range map[string]string{"deep-researcher": hands.WorkerLane, "computer-operator": hands.PersonalLane} {
		t.Run(agent, func(t *testing.T) {
			f := newIdentityFixture(t)
			ctx := t.Context()
			owner := f.root.Owner
			catalog := f.repo.AgentRegistry()
			if _, err := catalog.Install(ctx, owner, agent, agentregistry.InstallOptions{}); err != nil {
				t.Fatal(err)
			}
			blueprint, err := catalog.Resolve(ctx, owner, agent, 0)
			if err != nil || len(blueprint.Version.MountedSkills) != 1 {
				t.Fatalf("expected one mounted fixture skill: %v", err)
			}
			mount := blueprint.Version.MountedSkills[0]
			s, err := f.repo.OpenAgentSession(ctx, owner, agent, "signed bundle")
			if err != nil {
				t.Fatal(err)
			}
			p, err := f.hooks.ResolveExecutionSpec(ctx, s, engine.RunOverrides{})
			if err != nil {
				t.Fatal(err)
			}
			run := f.claim(t, ctx, s, nil)
			_, claims := f.bind(t, run, p)
			binding := hands.SkillBundlePermission(lane, mount.SkillName, mount.BundleDigest)
			other := hands.WorkerLane
			if lane == other {
				other = hands.PersonalLane
			}
			if !claims.Allows(binding) || !claims.Allows(hands.ScriptPermission(lane)) ||
				claims.Allows(hands.SkillBundlePermission(other, mount.SkillName, mount.BundleDigest)) ||
				claims.Allows(hands.SkillBundlePermission(lane, mount.SkillName, skillbundle.Digest([]byte("different archive")))) {
				t.Fatal("passport did not bind the authorized lane, skill and archive")
			}
			narrowed, err := f.hooks.ResolveExecutionSpec(ctx, s, engine.RunOverrides{ToolNames: []string{}})
			if err != nil {
				t.Fatal(err)
			}
			_, restricted := f.bind(t, run, narrowed)
			if restricted.Allows(binding) {
				t.Fatal("omitting script execution still minted a bundle capability")
			}
		})
	}
}

func TestRunIdentityHooksPreserveDerivedAndManualAuthority(t *testing.T) {
	ctx := context.Background()
	f := newIdentityFixture(t)
	narrow := engine.HarnessProfile{AgentID: api.DefaultAgentID, AgentVersion: 1, ToolNames: []string{"search_memory"}}
	rootProfile := engine.HarnessProfile{AgentID: api.DefaultAgentID, AgentVersion: 1, ToolNames: []string{"search_memory", "spawn_subagent"}}
	root := f.claim(t, ctx, f.root, nil)
	parent, c := f.bind(t, root, rootProfile)
	if c.Act.SpawnDepth != 0 || c.Act.Act != nil || !c.Allows("tool:spawn_subagent") || c.Allows("computer:personal:exec") {
		t.Fatal("primary authority exceeded the request")
	}

	origin, err := f.repo.AppendEvent(ctx, harness.SessionEvent{ID: newUUID(), Owner: f.root.Owner, DotID: f.dot.ID, SessionID: f.root.ID, Role: api.User, Modality: api.Text, Text: "delegate"}, 0)
	if err != nil {
		t.Fatal(err)
	}
	f.root.LastSeq = origin.Seq
	child, err := harness.Spawn(f.root, origin, newUUID())
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.hooks.ChildGrant(parent, f.root, child, f.hooks.Primary); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("delegation widened its live parent: %v", err)
	}
	grant, err := f.hooks.ChildGrant(parent, f.root, child, narrow)
	if err != nil {
		t.Fatal(err)
	}
	childRun := f.claim(t, store.WithRunFence(parent, root), child, grant)
	_, delegated := f.bind(t, childRun, narrow)
	a := delegated.Act
	if a.SpawnDepth != 1 || a.ParentSessionID != f.root.ID || a.Act == nil || a.Act.RunID != root.ID || a.Act.LeaseEpoch != root.LeaseEpoch || !slices.Equal(delegated.Scopes, []string{"tool:search_memory"}) {
		t.Fatal("delegated passport lost its parent or the narrowed scope")
	}
	if _, err = f.repo.CancelRun(ctx, root.Owner, root.ID); err != nil {
		t.Fatal(err)
	}
	if _, _, err = identity.PassportFromContext(parent); err == nil {
		t.Fatal("canceled root still has an active passport")
	}
	if _, err = f.hooks.ChildGrant(parent, f.root, child, narrow); err == nil {
		t.Fatal("canceled bound parent fell back to a fresh primary grant")
	}

	manual, err := harness.Manual(f.dot, newUUID(), harness.Task)
	if err != nil {
		t.Fatal(err)
	}
	if err = f.repo.CreateTask(ctx, manual); err != nil {
		t.Fatal(err)
	}
	if _, err = f.hooks.ChildGrant(ctx, f.root, manual, narrow); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("manual session received a synthetic parent", err)
	}
	manualRun := f.claim(t, ctx, manual, nil)
	_, manualClaims := f.bind(t, manualRun, narrow)
	if manualClaims.Act.Act != nil || manualClaims.Act.SpawnDepth != 0 || manualClaims.Act.ParentSessionID != "" || manualClaims.AgentID != api.DefaultAgentID {
		t.Fatal("manually opened task did not run as its own agent root")
	}

}

func TestRunIdentityHooksRejectExpiredLeaseAfterReclaim(t *testing.T) {
	f := newIdentityFixture(t)
	ctx := context.Background()
	root := f.claim(t, ctx, f.root, nil)
	old, _ := f.bind(t, root, f.hooks.Primary)
	if err := f.repo.RenewRunLease(ctx, root, time.Millisecond); err != nil {
		t.Fatal(err)
	}
	updated, err := f.repo.GetRun(ctx, root.Owner, root.ID)
	if err != nil {
		t.Fatal(err)
	}
	<-time.After(time.Until(updated.LeaseExpiresAt))
	if _, _, err := identity.PassportFromContext(old); !errors.Is(err, store.ErrStaleLeaseFence) {
		t.Fatalf("expired lease still issued a passport: %v", err)
	}
	next, err := f.repo.ClaimRun(ctx, "replacement", time.Minute)
	if err != nil || next == nil || next.ID != root.ID || next.LeaseEpoch != root.LeaseEpoch+1 {
		t.Fatal("replacement did not claim the expired run", err)
	}
	f.bind(t, *next, f.hooks.Primary)
	if _, _, err := identity.PassportFromContext(old); !errors.Is(err, store.ErrStaleLeaseFence) {
		t.Fatalf("old epoch resumed after reclaim: %v", err)
	}
}

func TestStoredGrantRequiresExplicitAgentReference(t *testing.T) {
	ctx := context.Background()
	f := newIdentityFixture(t)
	s, err := harness.Manual(f.dot, newUUID(), harness.Task)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.repo.CreateTask(ctx, s); err != nil {
		t.Fatal(err)
	}
	// Phase 4 grants carried only an actor, its capabilities and the depth.
	legacy, err := json.Marshal(map[string]any{
		"tenant_id": s.Owner.TenantID, "sub": s.Owner.UserID, "max_spawn_depth": 1,
		"act":    map[string]any{"dot_id": s.DotID, "session_id": f.root.ID},
		"scopes": []string{"tool:spawn_subagent"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := identity.RestoreParentGrant(legacy, s.Owner, s.DotID, f.root.ID); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("accepted an unbound persisted grant", err)
	}

}

func TestNewDelegatedTurnRefreshesBundleWithoutChangingPreviousRun(t *testing.T) {
	ctx := t.Context()
	f := newIdentityFixture(t)
	owner := f.root.Owner
	catalog := f.repo.AgentRegistry()
	const source = "team-lead"
	const target = "report-writer"
	const name = "report"
	install := func(id string, v agentregistry.Version) {
		t.Helper()
		if _, err := catalog.Create(ctx, owner, agentregistry.Definition{ID: id, Archetype: agentregistry.TaskSpecialist}, v); err != nil {
			t.Fatal(err)
		}
		if _, err := catalog.Install(ctx, owner, id, agentregistry.InstallOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	files := map[string]map[string]string{name: {"SKILL.md": "---\nname: report\ndescription: Test report\nsandbox: headless\n---\nRun the report.\n", "scripts/run.py": "print(1)\n"}}
	cas := skillbundle.NewMemory()
	f.service.configureRunIdentity(&f.hooks)
	publishBundle := func() string {
		t.Helper()
		r, err := skills.NewMemoryWithStore(ctx, files, nil, cas)
		if err != nil {
			t.Fatal(err)
		}
		f.hooks.Skills = r
		digest, ok := r.BundleDigest(name)
		if !ok {
			t.Fatal("bundle was not published")
		}
		return digest
	}
	first := publishBundle()
	v := agentregistry.Version{SystemPrompt: "Write reports", SandboxPolicy: agentregistry.EphemeralOnly, ToolPolicy: agentregistry.ToolPolicy{AllowedTools: []string{"run_skill_script", "load_skills"}}, MountedSkills: []agentregistry.MountedSkill{{SkillName: name, BundleDigest: first}}}
	install(target, v)
	lead := agentregistry.Version{SystemPrompt: "Delegate reports", SandboxPolicy: agentregistry.NoSandbox, ToolPolicy: agentregistry.ToolPolicy{AllowedTools: []string{"spawn_subagent"}}, HandoffAgentIDs: []string{target}}
	install(source, lead)
	parent, err := f.repo.OpenAgentSession(ctx, owner, source, "parent")
	if err != nil {
		t.Fatal(err)
	}
	profile := func(s harness.Session) engine.HarnessProfile {
		t.Helper()
		p, err := f.hooks.ResolveExecutionSpec(ctx, s, engine.RunOverrides{})
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	pr := f.claim(t, ctx, parent, nil)
	bound, _ := f.bind(t, pr, profile(parent))
	e, err := f.repo.AppendEvent(ctx, harness.SessionEvent{ID: newUUID(), Owner: owner, DotID: parent.DotID, SessionID: parent.ID, Role: api.User, Modality: api.Text, Text: "write a report"}, 0)
	if err != nil {
		t.Fatal(err)
	}
	parent.LastSeq = e.Seq
	child, err := harness.Spawn(parent, e, newUUID())
	if err != nil {
		t.Fatal(err)
	}
	child.AgentID, child.AgentVersion = target, 1
	p1, err := f.hooks.ResolveNewExecutionSpec(ctx, child, engine.RunOverrides{})
	if err != nil {
		t.Fatal(err)
	}
	original, err := f.hooks.ChildGrant(bound, parent, child, p1)
	if err != nil {
		t.Fatal(err)
	}
	cr := f.claim(t, store.WithRunFence(bound, pr), child, original)
	_, issued := f.bind(t, cr, p1)
	files[name]["scripts/run.py"] = "print(2)\n"
	second := publishBundle()
	v.MountedSkills[0].BundleDigest = second
	if _, err = catalog.Publish(ctx, owner, target, v); err != nil {
		t.Fatal(err)
	}
	p2 := profile(child)
	if p2.AgentVersion != 2 || first == second {
		t.Fatal("expected a new revision and archive")
	}
	if _, _, err = f.hooks.BindRun(ctx, cr, p2); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("old run adopted a new digest", err)
	}
	if err = f.service.checkLease(ctx, owner, *issued.Act); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("old passport passed online revocation", err)
	}
	refreshed, err := f.hooks.RefreshChildGrant(ctx, child, p2, original)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.repo.CancelRun(ctx, owner, cr.ID); err != nil {
		t.Fatal(err)
	}
	input, err := json.Marshal(engine.RunInput{Text: "another report", ParentGrant: refreshed})
	if err != nil {
		t.Fatal(err)
	}
	newRun, err := f.repo.CreateRun(ctx, store.Run{Owner: owner, SessionID: child.ID, DotID: child.DotID, ParentSessionID: parent.ID, Input: input})
	if err != nil {
		t.Fatal(err)
	}
	next, err := f.repo.ClaimRun(ctx, "next-worker", time.Minute)
	if err != nil || next == nil || next.ID != newRun.ID {
		t.Fatalf("did not claim fresh turn: %v", err)
	}
	_, updated := f.bind(t, *next, p2)
	oldPerm := hands.SkillBundlePermission(hands.WorkerLane, name, first)
	newPerm := hands.SkillBundlePermission(hands.WorkerLane, name, second)
	if !issued.Allows(oldPerm) || issued.Allows(newPerm) || !updated.Allows(newPerm) || updated.Allows(oldPerm) {
		t.Fatal("run did not retain its own archive identity")
	}
	lead.HandoffAgentIDs = nil
	if _, err = catalog.Publish(ctx, owner, source, lead); err != nil {
		t.Fatal(err)
	}
	if _, err = f.hooks.RefreshChildGrant(ctx, child, p2, original); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("revoked source handoff granted a new turn", err)
	}
}

func TestCurrentBlueprintRevokesAStillLeasedPassport(t *testing.T) {
	ctx := t.Context()
	f := newIdentityFixture(t)
	agents := f.repo.AgentRegistry()
	const agent = "workspace-reader"
	v1 := agentregistry.Version{SystemPrompt: "Inspect the workspace", SandboxPolicy: agentregistry.PersonalComputer, ToolPolicy: agentregistry.ToolPolicy{AllowedTools: []string{"computer_exec"}}}
	if _, err := agents.Create(ctx, f.root.Owner, agentregistry.Definition{ID: agent, Archetype: agentregistry.TaskSpecialist}, v1); err != nil {
		t.Fatal(err)
	}
	if _, err := agents.Install(ctx, f.root.Owner, agent, agentregistry.InstallOptions{}); err != nil {
		t.Fatal(err)
	}
	session, err := f.repo.OpenAgentSession(ctx, f.root.Owner, agent, "test")
	if err != nil {
		t.Fatal(err)
	}
	f.hooks.Agents = agents
	f.hooks.Worker = engine.DefaultWorkerProfile()
	f.service.configureRunIdentity(&f.hooks)
	r := f.claim(t, ctx, session, nil)
	p1, err := f.hooks.ResolveExecutionSpec(ctx, session, engine.RunOverrides{})
	if err != nil {
		t.Fatal(err)
	}
	bound, old := f.bind(t, r, p1)
	issued, _, err := identity.PassportFromContext(bound)
	if err != nil || old.AgentVersion != 1 || !old.Allows("computer:personal:exec") {
		t.Fatal("incorrect initial grant", err)
	}
	mux := http.NewServeMux()
	f.service.mountBrain(mux)
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	online, err := host.NewLeaseChecker(server.URL, f.keys[identity.Computerd])
	if err != nil {
		t.Fatal(err)
	}
	if err := online(ctx, session.Owner, *old.Act); err != nil {
		t.Fatal(err)
	}
	v2 := agentregistry.Version{SystemPrompt: "Read only artifacts", SandboxPolicy: agentregistry.NoSandbox, ToolPolicy: agentregistry.ToolPolicy{AllowedTools: []string{"read_artifact"}}}
	if _, err := agents.Publish(ctx, session.Owner, agent, v2, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := f.keys[identity.Computerd].VerifyPassport(issued, session.Owner, session.ID, "computer:personal:exec"); err != nil {
		t.Fatal("test requires an otherwise valid signature", err)
	}
	if err := online(ctx, session.Owner, *old.Act); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("old passport passed live check after publication", err)
	}
	if err := online(identity.LeaseReleaseContext(ctx), session.Owner, *old.Act); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("old agent revision accepted even for cleanup", err)
	}
	if _, _, err := identity.PassportFromContext(bound); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("runtime reused old passport", err)
	}
	p2, err := f.hooks.ResolveExecutionSpec(ctx, session, engine.RunOverrides{})
	if err != nil {
		t.Fatal(err)
	}
	_, fresh := f.bind(t, r, p2)
	if fresh.AgentVersion != 2 || fresh.Act.SessionID != old.Act.SessionID || fresh.Allows("computer:personal:exec") || !fresh.Allows("tool:read_artifact") {
		t.Fatal("new passport received outdated policy", fresh.Act)
	}
	if err := online(ctx, session.Owner, *fresh.Act); err != nil {
		t.Fatal("new passport cannot use same session", err)
	}
}

type failedLeaseStore struct {
	store.RunStore
	failLookup bool
}

func TestPersonalAgentHandoffRequiresInstallationAndBothRunCeilings(t *testing.T) {
	ctx := context.Background()
	f := newIdentityFixture(t)
	agents := f.repo.AgentRegistry()
	reg, err := skills.NewMemory(agentregistry.BuiltinSkillPackages(), nil)
	if err != nil {
		t.Fatal(err)
	}
	f.hooks.Agents = agents
	f.hooks.Skills = reg
	f.hooks.Worker = engine.DefaultWorkerProfile()
	f.hooks.Primary.ComputerAccess = false
	f.hooks.Primary.ToolNames = []string{"spawn_subagent"}
	f.service.configureRunIdentity(&f.hooks)
	rootProfile, err := f.hooks.ResolveExecutionSpec(ctx, f.root, engine.RunOverrides{})
	if err != nil {
		t.Fatal(err)
	}
	root := f.claim(t, ctx, f.root, nil)
	bound, pc := f.bind(t, root, rootProfile)
	if !pc.Allows("handoff:computer-operator") || pc.Allows("computer:personal:exec") {
		t.Fatal("parent's execution grant contains child's privileges")
	}
	origin, err := f.repo.AppendEvent(ctx, harness.SessionEvent{ID: newUUID(), Owner: f.root.Owner, DotID: f.dot.ID, SessionID: f.root.ID, Role: api.User, Modality: api.Text, Text: "delegate"}, 0)
	if err != nil {
		t.Fatal(err)
	}
	f.root.LastSeq = origin.Seq
	child, err := harness.Spawn(f.root, origin, newUUID())
	if err != nil {
		t.Fatal(err)
	}
	current, err := agents.Get(ctx, f.root.Owner, "computer-operator", 0)
	if err != nil {
		t.Fatal(err)
	}
	child.AgentID, child.AgentVersion = current.Version.AgentID, current.Version.Version
	target := engine.HarnessProfile{AgentID: child.AgentID, AgentVersion: child.AgentVersion, ToolNames: []string{"computer_exec"}, ComputerAccess: true, SandboxPolicy: agentregistry.PersonalComputer}
	if _, err = f.hooks.ChildGrant(bound, f.root, child, target); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("uninstalled personal specialist accepted", err)
	}
	if _, err = agents.Install(ctx, f.root.Owner, child.AgentID, agentregistry.InstallOptions{}); err != nil {
		t.Fatal(err)
	}
	outside := target
	outside.ToolNames = []string{"not_declared"}
	if _, err = f.hooks.ChildGrant(bound, f.root, child, outside); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("undeclared target tool accepted", err)
	}
	no := false
	f.hooks.Worker.AgentCeiling = &engine.RunOverrides{ComputerAccess: &no}
	if _, err = f.hooks.ChildGrant(bound, f.root, child, target); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("deployment ceiling exceeded", err)
	}
	f.hooks.Worker.AgentCeiling = nil
	grant, err := f.hooks.ChildGrant(bound, f.root, child, target)
	if err != nil {
		t.Fatal(err)
	}
	cr := f.claim(t, store.WithRunFence(bound, root), child, grant)
	_, claims := f.bind(t, cr, target)
	if claims.AgentID != child.AgentID || claims.AgentVersion != child.AgentVersion || claims.Act.Act.AgentID != api.DefaultAgentID || !claims.Allows("computer:personal:exec") {
		t.Fatal("incorrect specialist passport", claims.Act)
	}
	if _, _, err := f.hooks.BindRun(ctx, cr, rootProfile); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("bound child run to parent profile", err)
	}
	if _, err = f.repo.CancelRun(ctx, root.Owner, root.ID); err != nil {
		t.Fatal(err)
	}
	restricted, err := f.repo.CreateRun(ctx, store.Run{Owner: f.root.Owner, SessionID: f.root.ID, Input: json.RawMessage(`{"Text":"restricted"}`), Overrides: json.RawMessage(`{"computer_access":false}`)})
	if err != nil {
		t.Fatal(err)
	}
	next, err := f.repo.ClaimRun(ctx, "restricted-worker", time.Minute)
	if err != nil || next == nil || next.ID != restricted.ID {
		t.Fatal("failed to claim restricted root", err)
	}
	bound, _ = f.bind(t, *next, rootProfile)
	if _, err = f.hooks.ChildGrant(bound, f.root, child, target); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("explicit user restriction lost during handoff", err)
	}
}

func (s failedLeaseStore) GetRun(ctx context.Context, o api.Scope, id string) (store.Run, error) {
	if s.failLookup {
		return store.Run{}, errors.New("storage unavailable")
	}
	return s.RunStore.GetRun(ctx, o, id)
}

func (failedLeaseStore) CheckRunLease(context.Context, store.Run) error {
	return errors.New("storage unavailable")
}

func TestRunIdentityLeaseRPCOnlyAcceptsComputerd(t *testing.T) {
	f := newIdentityFixture(t)
	root := f.claim(t, context.Background(), f.root, nil)
	mux := http.NewServeMux()
	f.service.mountBrain(mux)
	cancellationOnly := false
	call := func(role string, owner api.Scope, sessionID string, epoch uint64, status int) {
		t.Helper()
		raw, err := json.Marshal(map[string]any{"owner": owner, "run_id": root.ID, "session_id": sessionID, "lease_epoch": epoch, "agent_id": api.DefaultAgentID, "agent_version": 1, "cancellation_only": cancellationOnly})
		if err != nil {
			t.Fatal(err)
		}
		token, err := f.keys[role].MintWorkload(identity.Runtime)
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest("POST", brainPrefix+"CheckLease", bytes.NewReader(raw))
		req.Header.Set("Authorization", "Bearer "+token)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != status {
			t.Fatalf("lease call from %s returned %d, want %d: %s", role, rec.Code, status, rec.Body)
		}
		if status == 503 {
			var problem brainFailure
			if json.Unmarshal(rec.Body.Bytes(), &problem) != nil || problem.Code != "lease_store_unavailable" {
				t.Fatalf("unexpected outage response: %s", rec.Body)
			}
		}
	}
	for _, role := range []string{identity.Gateway, identity.Realtime, identity.Runtime} {
		call(role, root.Owner, root.SessionID, root.LeaseEpoch, 401)
	}
	call(identity.Computerd, root.Owner, root.SessionID, root.LeaseEpoch, 200)
	call(identity.Computerd, api.Scope{TenantID: "other", UserID: root.Owner.UserID}, root.SessionID, root.LeaseEpoch, 403)
	call(identity.Computerd, root.Owner, newUUID(), root.LeaseEpoch, 403)
	call(identity.Computerd, root.Owner, root.SessionID, root.LeaseEpoch+1, 403)
	for _, failLookup := range []bool{true, false} {
		f.service.runs = failedLeaseStore{f.repo, failLookup}
		call(identity.Computerd, root.Owner, root.SessionID, root.LeaseEpoch, 503)
	}
	f.service.runs = f.repo
	if _, err := f.repo.CancelRun(context.Background(), root.Owner, root.ID); err != nil {
		t.Fatal(err)
	}
	call(identity.Computerd, root.Owner, root.SessionID, root.LeaseEpoch, 403)
	cancellationOnly = true
	call(identity.Runtime, root.Owner, root.SessionID, root.LeaseEpoch, 401)
	call(identity.Computerd, root.Owner, root.SessionID, root.LeaseEpoch, 410)
	call(identity.Computerd, root.Owner, newUUID(), root.LeaseEpoch, 403)
	call(identity.Computerd, api.Scope{TenantID: "other", UserID: root.Owner.UserID}, root.SessionID, root.LeaseEpoch, 403)
}

func TestAdmittedJobTracksExplicitOwnerCancelAcrossGracefulHandoff(t *testing.T) {
	f := newIdentityFixture(t)
	run := f.claim(t, t.Context(), f.root, nil)
	mux := http.NewServeMux()
	f.service.mountBrain(mux)
	srv := httptest.NewServer(mux)
	defer srv.Close()
	probe, err := host.NewLeaseChecker(srv.URL, f.keys[identity.Computerd])
	if err != nil {
		t.Fatal(err)
	}
	ctx := identity.CancellationProbeContext(t.Context())
	actor := identity.Actor{RunID: run.ID, SessionID: run.SessionID, AgentID: api.DefaultAgentID, AgentVersion: 1, LeaseEpoch: run.LeaseEpoch}
	if err = probe(ctx, run.Owner, actor); err != nil {
		t.Fatal(err)
	}
	if err = f.repo.ReleaseRunLease(t.Context(), run); err != nil {
		t.Fatal(err)
	}
	rescue, err := f.repo.ClaimRun(t.Context(), "another-runtime", time.Minute)
	if err != nil || rescue == nil || rescue.LeaseEpoch <= actor.LeaseEpoch {
		t.Fatal(rescue, err)
	}
	if err = probe(t.Context(), run.Owner, actor); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("retired passport still authorizes new work", err)
	}
	if err = probe(ctx, run.Owner, actor); err != nil {
		t.Fatal("admitted job did not survive handoff", err)
	}
	if _, err = f.service.cancelInteractiveRun(t.Context(), run.Owner, run.ID, false); err != nil {
		t.Fatal(err)
	}
	if err = probe(ctx, run.Owner, actor); !errors.Is(err, api.ErrRunCanceled) {
		t.Fatal("signed computer callback did not report owner cancellation", err)
	}
	actor.AgentID = "other-agent"
	if err = probe(ctx, run.Owner, actor); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("another agent observed the run", err)
	}
}

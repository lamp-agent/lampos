package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/skills"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

// Both servers are installed for the same user. The discovery transport records
// the server filters separately from the schemas that eventually reach a model.
type agentSpecTools struct {
	mu        sync.Mutex
	discovery []string
}

func (*agentSpecTools) List(context.Context, api.Scope) ([]providers.ToolDefinition, error) {
	return nil, errors.New("unscoped discovery")
}

func (*agentSpecTools) MCPGrants(_ api.Scope, servers []string) []string {
	var aliases []string
	for _, server := range servers {
		if server == "alpha" || server == "beta" {
			aliases = append(aliases, "mcp_"+server+"__lookup")
		}
	}
	return aliases
}

func (p *agentSpecTools) ListForServers(_ context.Context, owner api.Scope, servers []string) ([]providers.ToolDefinition, error) {
	if len(servers) > 1 {
		return nil, fmt.Errorf("expected scoped discovery, got %v", servers)
	}
	p.mu.Lock()
	p.discovery = append(p.discovery, strings.Join(servers, ","))
	p.mu.Unlock()
	var defs []providers.ToolDefinition
	for _, name := range append([]string{"web_search", "computer_exec", "fixture_admin"}, p.MCPGrants(owner, servers)...) {
		defs = append(defs, providers.ToolDefinition{Name: name, Description: name, Parameters: json.RawMessage(`{"type":"object"}`)})
	}
	return defs, nil
}

func (*agentSpecTools) Invoke(_ context.Context, _ api.Scope, c providers.ToolCall) (json.RawMessage, error) {
	return nil, fmt.Errorf("unexpected operational dispatch: %s", c.Name)
}

type agentSpecFixture struct {
	h        *DynamicHarness
	db       *store.Memory
	agents   *registry.Memory
	tools    *agentSpecTools
	bundles  *skillbundle.Memory
	a, b     harness.Session
	bVersion registry.Version
}

type agentSpecChat func(context.Context, providers.Role, providers.ChatRequest, func(providers.ChatDelta) error) error

func TestAgentIFCDeploymentCanOnlyNarrow(t *testing.T) {
	ctx := t.Context()
	f := newAgentSpecFixture(t, nil)
	v := f.bVersion
	publish := func(mode string, block bool) {
		t.Helper()
		v.IFCPolicy, v.BlockUnaligned = mode, block
		v.AllowedEgressDomains = []string{"Docs.Example", "billing.example"}
		if _, err := f.agents.Publish(ctx, f.b.Owner, f.b.AgentID, v); err != nil {
			t.Fatal(err)
		}
	}
	check := func(mode string, block bool, domains ...string) {
		t.Helper()
		p, err := f.h.ResolveExecutionSpec(ctx, f.b, RunOverrides{})
		if err != nil || p.IFCPolicy != mode || p.BlockUnaligned != block || !slices.Equal(p.AllowedEgressDomains, domains) {
			t.Fatalf("effective policy %q block=%t domains=%v err=%v", p.IFCPolicy, p.BlockUnaligned, p.AllowedEgressDomains, err)
		}
		if len(p.AllowedEgressDomains) > 0 {
			p.AllowedEgressDomains[0] = "changed.example"
		}
	}
	check(api.IFCStrictHITL, false)
	publish(api.IFCAuditOnly, false)
	check(api.IFCAuditOnly, false, "billing.example", "docs.example")
	f.h.cfg.Worker.IFCPolicy, f.h.cfg.Worker.BlockUnaligned = api.IFCCleanRoom, true
	f.h.cfg.Worker.AllowedEgressDomains = []string{"docs.example", "other.example"}
	check(api.IFCCleanRoom, true, "docs.example")
	f.h.cfg.Worker.IFCPolicy = api.IFCStrictHITL
	check(api.IFCStrictHITL, true, "docs.example")
	publish(api.IFCStrictHITL, true)
	f.h.cfg.Worker.IFCPolicy, f.h.cfg.Worker.BlockUnaligned = api.IFCAuditOnly, false
	f.h.cfg.Worker.AllowedEgressDomains = []string{}
	check(api.IFCStrictHITL, true)
}

func TestIFCSettingsApplyWithDefaultModelRole(t *testing.T) {
	db := store.NewMemory()
	_, room, err := db.EnsureDot(t.Context(), api.Scope{TenantID: "tenant", UserID: "owner"})
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{Store: db, Primary: HarnessProfile{IFCPolicy: api.IFCCleanRoom, BlockUnaligned: true, AllowedEgressDomains: []string{"Docs.Example"}},
		Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
			return providers.Loopback{}, nil
		}}
	h, err := NewProfileFixture(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	p, err := h.ResolveExecutionSpec(t.Context(), room, RunOverrides{})
	if err != nil || p.IFCPolicy != api.IFCCleanRoom || !p.BlockUnaligned || !slices.Equal(p.AllowedEgressDomains, []string{"docs.example"}) {
		t.Fatal("default model selection discarded operator IFC settings", err)
	}
}

func TestSkillBundleGrantUsesCurrentMountAndNarrowedExecutionPolicy(t *testing.T) {
	ctx := t.Context()
	f := newAgentSpecFixture(t, nil)
	v := f.bVersion
	v.ToolPolicy.AllowedTools = append(slices.Clone(v.ToolPolicy.AllowedTools), "run_skill_script")
	if _, err := f.agents.Publish(ctx, f.b.Owner, f.b.AgentID, v); err != nil {
		t.Fatal(err)
	}
	check := func(o RunOverrides, name, wantLane, wantDigest string) {
		t.Helper()
		p, err := f.h.ResolveExecutionSpec(ctx, f.b, o)
		if err != nil {
			t.Fatal(err)
		}
		if lane, digest := p.SkillBundle(name); lane != wantLane || digest != wantDigest {
			t.Fatalf("skill %s got (%s, %s), want (%s, %s)", name, lane, digest, wantLane, wantDigest)
		}
	}
	m := v.MountedSkills[0]
	check(RunOverrides{}, m.SkillName, hands.PersonalLane, m.BundleDigest)
	denied := false
	for _, o := range []RunOverrides{{ComputerAccess: &denied}, {SkillNames: []string{}}, {ToolNames: []string{}}} {
		check(o, m.SkillName, "", "")
	}
	research, err := f.agents.Get(ctx, f.b.Owner, "deep-researcher", 0)
	if err != nil {
		t.Fatal(err)
	}
	other := research.Version.MountedSkills[0]
	check(RunOverrides{}, other.SkillName, "", "")
	v.MountedSkills = []registry.MountedSkill{other}
	v.SandboxPolicy = registry.EphemeralOnly
	if _, err := f.agents.Publish(ctx, f.b.Owner, f.b.AgentID, v); err != nil {
		t.Fatal(err)
	}
	check(RunOverrides{}, m.SkillName, "", "")
	check(RunOverrides{}, other.SkillName, hands.WorkerLane, other.BundleDigest)
}

func newAgentSpecFixture(t *testing.T, chat agentSpecChat) agentSpecFixture {
	t.Helper()
	ctx := t.Context()
	agents := registry.NewMemory()
	seeds, err := registry.Builtins()
	if err != nil {
		t.Fatal(err)
	}
	if err := agents.Seed(ctx, seeds); err != nil {
		t.Fatal(err)
	}
	db := store.NewMemoryWithRegistry(agents)
	owner := api.Scope{TenantID: "agent-fixture", UserID: "same-owner"}
	if _, _, err := db.EnsureDot(ctx, owner); err != nil {
		t.Fatal(err)
	}
	bundles := skillbundle.NewMemory()
	skillSource, err := skills.NewWithPackages(ctx, "", nil, bundles, registry.BuiltinSkillPackages())
	if err != nil {
		t.Fatal(err)
	}
	mounts := map[string][]registry.MountedSkill{}
	for _, seed := range seeds {
		mounts[seed.Definition.ID] = seed.Version.MountedSkills
	}
	a := registry.Version{
		SystemPrompt:       "companion A private instructions",
		ModelRoleOverrides: map[string]providers.Role{"chat": providers.DotChat},
		ToolPolicy: registry.ToolPolicy{
			AllowedTools:      []string{"web_search", "load_skills", "spawn_subagent"},
			AllowedMCPServers: []string{"alpha"},
		},
		MountedSkills:   mounts["deep-researcher"],
		SandboxPolicy:   registry.EphemeralOnly,
		HandoffAgentIDs: []string{"agent-b", "deep-researcher"},
	}
	b := registry.Version{
		SystemPrompt:       "specialist B first edition",
		ModelRoleOverrides: map[string]providers.Role{"chat": providers.Worker},
		ToolPolicy: registry.ToolPolicy{
			AllowedTools:      []string{"computer_exec", "load_skills"},
			AllowedMCPServers: []string{"beta"},
		},
		MountedSkills: mounts["computer-operator"],
		SandboxPolicy: registry.PersonalComputer,
	}
	open := func(id, archetype, persona string, version registry.Version) harness.Session {
		t.Helper()
		if _, err := agents.Create(ctx, owner, registry.Definition{ID: id, Archetype: archetype, Visibility: registry.Private}, version); err != nil {
			t.Fatal(err)
		}
		if _, err := agents.Install(ctx, owner, id, registry.InstallOptions{CustomPersonaOverride: persona}); err != nil {
			t.Fatal(err)
		}
		s, err := db.OpenAgentSession(ctx, owner, id, "test session")
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	specialist := open("agent-b", registry.TaskSpecialist, "specialist persona", b)
	parent := open("agent-a", registry.Companion, "parent persona", a)
	probe := &agentSpecTools{}
	primary := DefaultPrimaryProfile()
	primary.ToolNames = append(primary.ToolNames, "fixture_admin", "mcp_alpha__lookup")
	primary.SkillNames = []string{"lamp-workspace-inventory", "lamp-research-report"}
	h, err := New(Config{Store: db, Agents: agents, Skills: skillSource, Tools: probe, Primary: primary, ActiveToolThreshold: 32, Chat: func(_ context.Context, role providers.Role) (providers.ChatProvider, error) {
		return scriptModel{next: func(ctx context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
			return chat(ctx, role, req, emit)
		}}, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.Close)
	return agentSpecFixture{h: h, db: db, agents: agents, tools: probe, bundles: bundles, a: parent, b: specialist, bVersion: b}
}

func TestAgentSpecDefaultDotCannotInheritUndeclaredDeploymentTools(t *testing.T) {
	ctx := t.Context()
	var captured providers.ChatRequest
	f := newAgentSpecFixture(t, func(_ context.Context, _ providers.Role, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		captured = req
		return finish(emit)
	})
	_, dot, err := f.db.EnsureDot(ctx, f.a.Owner)
	if err != nil {
		t.Fatal(err)
	}
	resolved, err := f.agents.Resolve(ctx, dot.Owner, dot.AgentID, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.h.RunTurn(ctx, dot.Owner, dot.ID, TurnInput{Text: "list available tools"}, nil); err != nil {
		t.Fatal(err)
	}
	if len(captured.Messages) == 0 || len(captured.Messages[0].Parts) == 0 || captured.Messages[0].Parts[0].Text != resolved.Version.SystemPrompt {
		t.Fatalf("default Dot lost its versioned prompt: %+v", captured.Messages)
	}
	var names []string
	for _, d := range captured.Tools {
		names = append(names, d.Name)
		if !slices.Contains(resolved.Version.ToolPolicy.AlwaysLoadedTools, d.Name) && !slices.Contains(resolved.Version.ToolPolicy.AllowedTools, d.Name) {
			t.Errorf("undeclared tool exposed to Dot: %s", d.Name)
		}
	}
	if !slices.Contains(names, "spawn_subagent") {
		t.Error("Dot's granted handoff tool missing", names)
	}
	for _, o := range []RunOverrides{{ToolNames: []string{"fixture_admin"}}, {SkillNames: []string{"lamp-workspace-inventory"}}, {ToolNames: []string{"mcp_alpha__lookup"}}} {
		if err := f.h.RunTurn(ctx, dot.Owner, dot.ID, TurnInput{Text: "attempt to expand Dot grants", Overrides: o}, nil); !errors.Is(err, api.ErrUnauthorizedForAgent) {
			t.Errorf("Dot override %+v: %v", o, err)
		}
	}
}

func TestAgentSpecModelHandoffUsesCurrentTargetWithinCallerLimits(t *testing.T) {
	for _, limited := range []bool{false, true} {
		t.Run(fmt.Sprintf("explicit-computer-off=%t", limited), func(t *testing.T) {
			recorder := runtimeRecorder(t)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			workers := make(chan agentSpecRequest, 2)
			var receipt struct {
				SessionID    string `json:"session_id"`
				AgentID      string `json:"agent_id"`
				AgentVersion int    `json:"agent_version"`
			}
			f := newAgentSpecFixture(t, func(ctx context.Context, role providers.Role, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
				if role == providers.Worker {
					select {
					case workers <- agentSpecRequest{role, r}:
					case <-ctx.Done():
						return ctx.Err()
					}
					return finish(emit)
				}
				last := r.Messages[len(r.Messages)-1]
				if last.Role == api.User {
					calls := []providers.ToolCall{
						call("allowed", "spawn_subagent", `{"target_agent_id":"agent-b","task":"delegated work","mode":"queued"}`),
						call("unlisted", "spawn_subagent", `{"target_agent_id":"computer-operator","task":"outside the handoff policy","mode":"queued"}`),
						call("uninstalled", "spawn_subagent", `{"target_agent_id":"deep-researcher","task":"listed system agent without binding","mode":"queued"}`),
					}
					if limited {
						calls = append(calls, call("expanded", "spawn_subagent", `{"target_agent_id":"agent-b","task":"attempt to regain computer access","overrides":{"computer_access":true}}`))
					}
					return batch(emit, calls...)
				}
				seen := map[string]bool{}
				for _, m := range r.Messages {
					if m.Role != api.Tool || len(m.Parts) == 0 {
						continue
					}
					body := m.Parts[0].Text
					seen[m.ToolCallID] = true
					switch m.ToolCallID {
					case "allowed":
						if err := json.Unmarshal([]byte(body), &receipt); err != nil || receipt.AgentID != "agent-b" || receipt.AgentVersion != 2 || receipt.SessionID == "" {
							return fmt.Errorf("bad handoff receipt %s: %v", body, err)
						}
					case "unlisted", "uninstalled", "expanded":
						if !strings.Contains(body, api.ErrUnauthorizedForAgent.Error()) {
							return fmt.Errorf("handoff %s should report agent denial: %s", m.ToolCallID, body)
						}
					}
				}
				if !seen["allowed"] || !seen["unlisted"] || !seen["uninstalled"] || limited && !seen["expanded"] {
					return fmt.Errorf("missing canonical results: %v", seen)
				}
				return finish(emit)
			})
			if _, err := f.agents.Install(ctx, f.a.Owner, "computer-operator", registry.InstallOptions{}); err != nil {
				t.Fatal(err)
			}
			v2 := f.bVersion
			v2.SystemPrompt = "specialist B at handoff"
			if _, err := f.agents.Publish(ctx, f.b.Owner, f.b.AgentID, v2); err != nil {
				t.Fatal(err)
			}
			var overrides RunOverrides
			if limited {
				off := false
				overrides.ComputerAccess = &off
			}
			if err := f.h.RunTurn(ctx, f.a.Owner, f.a.ID, TurnInput{Text: "hand off", Overrides: overrides}, nil); err != nil {
				t.Fatal(err)
			}
			admitted := 0
			for _, span := range recorder.Ended() {
				for _, event := range span.Events() {
					if event.Name != "lamp.agent.delegated" {
						continue
					}
					admitted++
					fields := map[string]string{}
					for _, attr := range event.Attributes {
						fields[string(attr.Key)] = attr.Value.Emit()
					}
					if span.Name() != "execute_tool" || fields["lamp.delegation_kind"] != "handoff" ||
						fields["lamp.child_agent_id"] != receipt.AgentID || fields["lamp.child_run_id"] != dispatchID("delegated-run", receipt.SessionID) ||
						fields["lamp.parent_run_id"] == "" || fields["lamp.parent_run_id"] != spanValue(span, "lamp.run_id") {
						t.Fatalf("invalid specialist handoff attribution: %v", fields)
					}
				}
			}
			if admitted != 1 {
				t.Fatalf("expected exactly one authorized handoff, got %d", admitted)
			}
			child, err := f.db.Get(ctx, f.a.Owner, receipt.SessionID)
			if err != nil || child.AgentID != receipt.AgentID || child.AgentVersion != 2 || child.Owner != f.a.Owner || child.ParentSessionID != f.a.ID || child.SpawnedFromEventID == "" {
				t.Fatal("child provenance", child, err)
			}
			var ceiling RunOverrides
			if err := json.Unmarshal([]byte(child.DelegationCeiling), &ceiling); err != nil || ceiling.ComputerAccess == nil || *ceiling.ComputerAccess == limited {
				t.Fatal("persisted handoff ceiling", child.DelegationCeiling, err)
			}
			wanted := []string{"load_skills", "mcp_beta__lookup"}
			if !limited {
				wanted = append(wanted, "computer_exec")
			}
			assertWorker := func(prompt string) {
				t.Helper()
				select {
				case r := <-workers:
					assertAgentSpecRequest(t, r, providers.Worker, prompt, "specialist persona", "lamp-workspace-inventory", "lamp-research-report", wanted...)
				case <-ctx.Done():
					t.Fatal("delegated worker failed to reach model", ctx.Err())
				}
			}
			assertWorker(v2.SystemPrompt)
			v3 := f.bVersion
			v3.SystemPrompt = "specialist B after handoff"
			if _, err := f.agents.Publish(ctx, f.b.Owner, f.b.AgentID, v3); err != nil {
				t.Fatal(err)
			}
			if err := f.h.RunTurn(ctx, child.Owner, child.ID, TurnInput{Text: "continue handoff"}, nil); err != nil {
				t.Fatal(err)
			}
			assertWorker(v3.SystemPrompt)
			if limited {
				on := true
				if err := f.h.RunTurn(ctx, child.Owner, child.ID, TurnInput{Text: "new direct turn", Overrides: RunOverrides{ComputerAccess: &on}}, nil); !errors.Is(err, api.ErrUnauthorizedForAgent) {
					t.Errorf("continued child regained computer access: %v", err)
				}
			}
		})
	}
}

type agentSpecRequest struct {
	role providers.Role
	req  providers.ChatRequest
}

func assertAgentSpecRequest(t *testing.T, got agentSpecRequest, role providers.Role, prompt, persona, skill, forbiddenSkill string, tools ...string) {
	t.Helper()
	msgs := got.req.Messages
	if got.role != role || len(msgs) < 2 || msgs[0].Role != api.System || len(msgs[0].Parts) != 1 || msgs[0].Parts[0].Text != prompt ||
		msgs[1].Role != api.System || len(msgs[1].Parts) != 1 || msgs[1].Parts[0].Text != "User persona preference: "+persona {
		t.Fatalf("model context: role %s messages %+v", got.role, msgs)
	}
	var names []string
	for _, d := range got.req.Tools {
		names = append(names, d.Name)
		if d.Name == "load_skills" && (!strings.Contains(d.Description, skill) || strings.Contains(d.Description, forbiddenSkill)) {
			t.Fatalf("wrong pinned catalog: %s", d.Description)
		}
	}
	slices.Sort(names)
	slices.Sort(tools)
	if !slices.Equal(names, tools) {
		t.Fatalf("model tools %v, want %v", names, tools)
	}
}

func TestAgentSpecConcurrentTurnsUseCurrentPublication(t *testing.T) {
	const digestMarker = "Read the CAS bytes selected by this publication."
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	modelCalls := make(chan agentSpecRequest, 4)
	release := make(chan struct{})
	f := newAgentSpecFixture(t, func(ctx context.Context, role providers.Role, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		select {
		case modelCalls <- agentSpecRequest{role, req}:
		case <-ctx.Done():
			return ctx.Err()
		}
		select {
		case <-release:
		case <-ctx.Done():
			return ctx.Err()
		}
		last := req.Messages[len(req.Messages)-1]
		switch {
		case last.Role == api.User && last.Parts[0].Text == "reuse an old tool proposal":
			return batch(emit, call("revoked", "computer_exec", "{}"))
		case last.Role == api.Tool && last.ToolCallID == "revoked":
			if len(last.Parts) == 0 || !strings.Contains(last.Parts[0].Text, api.ErrUnauthorizedForAgent.Error()) {
				return fmt.Errorf("replayed proposal reached revoked tool: %+v", last)
			}
			return batch(emit, call("current-cas", "load_skills", `{"skills":[{"skill_name":"lamp-research-report"}]}`))
		case last.Role == api.Tool && last.ToolCallID == "current-cas":
			if len(last.Parts) == 0 || !strings.Contains(last.Parts[0].Text, digestMarker) {
				return fmt.Errorf("current skill mount used a mutable alias: %+v", last)
			}
		}
		return finish(emit)
	})
	done := make(chan error, 2)
	for _, s := range []harness.Session{f.a, f.b} {
		go func() { done <- f.h.RunTurn(ctx, s.Owner, s.ID, TurnInput{Text: "concurrent " + s.AgentID}, nil) }()
	}
	byRole := map[providers.Role]agentSpecRequest{}
	for range 2 {
		select {
		case r := <-modelCalls:
			byRole[r.role] = r
		case err := <-done:
			t.Fatalf("turn exited before both agents reached inference: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	close(release)
	for range 2 {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	const research = "lamp-research-report"
	const inventory = "lamp-workspace-inventory"
	assertAgentSpecRequest(t, byRole[providers.DotChat], providers.DotChat, "companion A private instructions", "parent persona", research, inventory, "web_search", "mcp_alpha__lookup", "load_skills", "spawn_subagent")
	assertAgentSpecRequest(t, byRole[providers.Worker], providers.Worker, f.bVersion.SystemPrompt, "specialist persona", inventory, research, "computer_exec", "mcp_beta__lookup", "load_skills")
	f.tools.mu.Lock()
	seen := slices.Clone(f.tools.discovery)
	f.tools.mu.Unlock()
	slices.Sort(seen)
	if !slices.Equal(seen, []string{"alpha", "beta"}) {
		t.Fatal("discovery traversed unexpected servers", seen)
	}
	inFlight, err := f.h.ResolveExecutionSpec(ctx, f.b, RunOverrides{})
	if err != nil {
		t.Fatal(err)
	}
	staleDefs := byRole[providers.Worker].req.Tools
	v2 := f.bVersion
	v2.SystemPrompt = "specialist B second edition"
	v2.ToolPolicy = registry.ToolPolicy{AllowedTools: []string{"web_search", "load_skills"}, AllowedMCPServers: []string{"alpha"}}
	v2.SandboxPolicy = registry.EphemeralOnly
	releaseFiles := registry.BuiltinSkillPackages()[research]
	releaseFiles["SKILL.md"] += "\n" + digestMarker
	releaseSkills, err := skills.NewMemoryWithStore(ctx, map[string]map[string]string{research: releaseFiles}, nil, f.bundles)
	if err != nil {
		t.Fatal(err)
	}
	digest, ok := releaseSkills.BundleDigest(research)
	if !ok {
		t.Fatal("release package missing")
	}
	v2.MountedSkills = []registry.MountedSkill{{SkillName: research, BundleDigest: digest}}
	if _, err := f.agents.Publish(ctx, f.b.Owner, f.b.AgentID, v2); err != nil {
		t.Fatal(err)
	}
	if _, _, err := f.h.plan(ctx, f.b, inFlight, &viewState{}, false); !errors.Is(err, api.ErrUnauthorizedForAgent) {
		t.Fatalf("stale discovery reached previous MCP server: %v", err)
	}
	if _, err := f.h.invoke(ctx, f.b, harness.SessionEvent{}, inFlight, staleDefs, call("in-flight", "computer_exec", "{}")); !errors.Is(err, api.ErrUnauthorizedForAgent) {
		t.Fatalf("in-flight inference retained revoked computer grant: %v", err)
	}
	if err := f.h.RunTurn(ctx, f.b.Owner, f.b.ID, TurnInput{Text: "reuse an old tool proposal"}, nil); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		assertAgentSpecRequest(t, <-modelCalls, providers.Worker, v2.SystemPrompt, "specialist persona", research, inventory, "web_search", "mcp_alpha__lookup", "load_skills")
	}
	f.tools.mu.Lock()
	nextDiscovery := slices.Clone(f.tools.discovery[len(seen):])
	f.tools.mu.Unlock()
	if !slices.Equal(nextDiscovery, []string{"alpha", "alpha", "alpha"}) {
		t.Fatalf("new publication accessed a revoked server: %v", nextDiscovery)
	}
	newB, err := f.db.OpenAgentSession(ctx, f.b.Owner, f.b.AgentID, "after publication")
	if err != nil {
		t.Fatal(err)
	}
	if err := f.h.RunTurn(ctx, newB.Owner, newB.ID, TurnInput{Text: "new session"}, nil); err != nil {
		t.Fatal(err)
	}
	assertAgentSpecRequest(t, <-modelCalls, providers.Worker, v2.SystemPrompt, "specialist persona", research, inventory, "web_search", "mcp_alpha__lookup", "load_skills")
	on := true
	for _, o := range []RunOverrides{{ComputerAccess: &on}, {SkillNames: []string{inventory}}, {ToolNames: []string{"mcp_beta__lookup"}}} {
		if err := f.h.RunTurn(ctx, f.a.Owner, f.a.ID, TurnInput{Text: "attempt privilege expansion", Overrides: o}, nil); !errors.Is(err, api.ErrUnauthorizedForAgent) {
			t.Fatalf("turn accepted override %+v: %v", o, err)
		}
	}
	p, err := f.h.ResolveExecutionSpec(ctx, f.a, RunOverrides{})
	if err != nil {
		t.Fatal(err)
	}
	defs, err := f.h.available(ctx, f.a, p)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []providers.ToolCall{call("bad-pc", "computer_exec", "{}"), call("bad-mcp", "mcp_beta__lookup", "{}"), call("bad-skill", "load_skills", `{"skills":[{"skill_name":"lamp-workspace-inventory"}]}`)} {
		if _, err := f.h.invoke(ctx, f.a, harness.SessionEvent{}, p, defs, c); !errors.Is(err, api.ErrUnauthorizedForAgent) {
			t.Errorf("dispatch %s: %v", c.Name, err)
		}
	}
}

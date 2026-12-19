package engine

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/builtins"
	"github.com/lamp-agent/lampos/harness/codemode"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

func TestEdgeDurableTurnPinsMountAndFencesCodeMode(t *testing.T) {
	for _, mode := range []string{"direct", "code", "rebound", "publication"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			repo := store.NewMemory()
			agents := repo.AgentRegistry()
			owner := api.Scope{TenantID: "customer", UserID: "reader"}
			const id = "workspace-reader"
			blueprint := registry.Version{SystemPrompt: "Inspect the paired workspace.", SandboxPolicy: registry.HybridEdgeCloud, ToolPolicy: registry.ToolPolicy{AllowedTools: []string{"edge_read_file", "edge_list_files", "run_tool_script", "computer_exec", "expose_port"}}, HarnessDefaults: registry.HarnessDefaults{CodeModeEnabled: true}}
			if _, err := agents.Create(ctx, owner, registry.Definition{ID: id, Archetype: registry.Companion}, blueprint); err != nil {
				t.Fatal(err)
			}
			if _, err := agents.Install(ctx, owner, id, registry.InstallOptions{}); err != nil {
				t.Fatal(err)
			}
			session, err := repo.OpenAgentSession(ctx, owner, id, "")
			if err != nil {
				t.Fatal(err)
			}
			target := edge.Target{DeviceID: "laptop", MountID: "repo"}
			vm, err := codemode.New(codemode.Limits{})
			if err != nil {
				t.Fatal(err)
			}
			calls := 0
			model := scriptModel{next: func(_ context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
				last := req.Messages[len(req.Messages)-1]
				if last.Role == api.User {
					for _, def := range req.Tools {
						if def.Name == "computer_exec" || def.Name == "expose_port" {
							t.Fatalf("cloud fallback offered: %s", def.Name)
						}
					}
					if mode == "code" {
						return batch(emit, codeCall("script", `return tools.edge_read_file({path:"src/README.md"});`))
					}
					return batch(emit, call("entry", "edge_read_file", `{"path":"src/README.md"}`))
				}
				if mode == "direct" || mode == "code" {
					if !strings.Contains(last.Parts[0].Text, "fixture contents") {
						t.Fatalf("unexpected tool result %s", last.Parts[0].Text)
					}
				}
				return finish(emit)
			}}
			h, err := New(Config{Store: repo, Durable: &controlledRuns{RunStore: repo}, Agents: agents, CodeMode: vm,
				EdgeBinding: func(_ context.Context, o api.Scope, s string) (edge.Target, error) {
					if o != owner || s != session.ID {
						return edge.Target{}, api.ErrForbidden
					}
					return target, nil
				},
				EdgeDispatch: func(_ context.Context, o api.Scope, q edge.Request) (edge.Response, error) {
					calls++
					if q.Validate() != nil || o != owner || q.Owner != owner || q.SessionID != session.ID || q.AgentID != id || q.AgentVersion != 1 || q.DeviceID != "laptop" || q.MountID != "repo" || q.Operation != edge.Read || q.Path != "src/README.md" || q.Passport != "" {
						t.Fatalf("incorrect delegated request %+v", q)
					}
					return edge.Response{Content: []byte("fixture contents")}, nil
				}, Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil }})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(h.Close)
			for _, o := range []RunOverrides{{TargetEdgeDeviceID: "laptop"}, {TargetEdgeDeviceID: "other", TargetMountID: "repo"}} {
				if _, err = h.SubmitRun(ctx, owner, session.ID, "bad", TurnInput{Text: "read", Overrides: o}); err == nil {
					t.Fatal("accepted unmatched target")
				}
			}
			input := TurnInput{Text: "read"}
			run, err := h.SubmitRun(ctx, owner, session.ID, "work", input)
			if err != nil {
				t.Fatal(err)
			}
			var persisted RunInput
			if err = json.Unmarshal(run.Input, &persisted); err != nil || persisted.EdgeWorkspace == nil || persisted.EdgeWorkspace.Target != target {
				t.Fatal("missing admission snapshot", err)
			}
			run = claimStepTest(t, repo, "runtime")
			for i := 0; i < 2; i++ {
				run, err = h.ExecuteRunStep(ctx, run)
				if err != nil {
					t.Fatal(err)
				}
			}
			if mode == "rebound" {
				target.MountID = "other"
			}
			if mode == "publication" {
				if _, err = agents.Publish(ctx, owner, id, blueprint); err != nil {
					t.Fatal(err)
				}
			}
			committed, err := h.SubmitRun(ctx, owner, session.ID, "work", input)
			if err != nil || committed.ID != run.ID || string(committed.Input) != string(run.Input) {
				t.Fatal("retry altered admitted workspace", err)
			}
			run, err = untilCodeStops(t, h, run)
			if mode == "publication" || mode == "rebound" {
				if calls != 0 {
					t.Fatal("stale dispatch escaped")
				}
				return
			}
			if err != nil || calls != 1 || run.Status != store.RunCompleted {
				t.Fatalf("status=%s calls=%d err=%v", run.Status, calls, err)
			}
		})
	}
}

func TestEdgeProfilesSeparateChildHostAndCloudCapabilities(t *testing.T) {
	p := DefaultPrimaryProfile()
	p.AgentID = "reader"
	p.ComputerAccess = true
	p.SandboxPolicy = api.AgentSandboxHybridEdge
	p.ToolNames = []string{"computer_browser_snapshot", "edge_read_file", "computer_exec", "computer_install", "computer_terminal", "computer_browser_shell", "expose_port", "list_ports", "edge_write_file", "edge_proxy_port", "run_skill_script"}
	for _, name := range p.ToolNames {
		want := name == "edge_read_file" || name == "edge_write_file" || name == "computer_browser_snapshot" || name == "run_skill_script"
		if p.GrantsTool(name) != want {
			t.Fatal(name)
		}
	}
	child, err := delegatedOverrides(p, p, "", RunOverrides{})
	if err != nil || slices.Contains(child.ToolNames, "edge_read_file") {
		t.Fatal("child inherited mount access", err)
	}
	if _, err = delegatedOverrides(p, p, "", RunOverrides{TargetEdgeDeviceID: "device", TargetMountID: "mount"}); !errors.Is(err, api.ErrUnauthorizedForAgent) {
		t.Fatal("child accepted target", err)
	}
	p.SandboxPolicy = api.AgentSandboxClientEdge
	if !p.GrantsTool("edge_read_file") || p.GrantsTool("computer_browser_snapshot") || p.GrantsTool("run_skill_script") {
		t.Fatal("client-edge offered cloud computation")
	}
	s := harness.Session{Owner: api.Scope{TenantID: "tenant", UserID: "user"}, ID: "session", AgentID: p.AgentID}
	r := edgeRunContext{Target: edge.Target{DeviceID: "device", MountID: "mount"}, Owner: s.Owner, SessionID: "some-other-session", RunID: "run", Epoch: 1}
	h := &DynamicHarness{cfg: Config{EdgeBinding: func(context.Context, api.Scope, string) (edge.Target, error) {
		t.Fatal("foreign session consulted binding")
		return edge.Target{}, nil
	}, EdgeDispatch: func(context.Context, api.Scope, edge.Request) (edge.Response, error) {
		t.Fatal("foreign session dispatched")
		return edge.Response{}, nil
	}}}
	if _, err = h.edgeRequest(context.WithValue(t.Context(), edgeRunKey{}, r), s, p, call("call", "edge_read_file", `{"path":"f"}`)); !errors.Is(err, api.ErrForbidden) {
		t.Fatal(err)
	}
}

func TestEdgeExecRequiresCurrentMountAndExactHumanDecision(t *testing.T) {
	const tool = "edge_exec_command"
	const args = `{"argv":["go","version"],"cwd":".","timeout_seconds":5}`
	for _, scenario := range []string{"approved", "rejected", "revoked", "read-only", "uncertain"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := t.Context()
			db := store.NewMemory()
			owner := api.Scope{TenantID: "customer", UserID: "operator"}
			agents := db.AgentRegistry()
			const agent = "local-builder"
			blueprint := registry.Version{SystemPrompt: "Inspect the local toolchain.", SandboxPolicy: registry.ClientEdge, ToolPolicy: registry.ToolPolicy{AllowedTools: []string{tool}}}
			if _, err := agents.Create(ctx, owner, registry.Definition{ID: agent, Archetype: registry.Companion}, blueprint); err != nil {
				t.Fatal(err)
			}
			if _, err := agents.Install(ctx, owner, agent, registry.InstallOptions{}); err != nil {
				t.Fatal(err)
			}
			session, err := db.OpenAgentSession(ctx, owner, agent, "")
			if err != nil {
				t.Fatal(err)
			}
			target := edge.Target{DeviceID: "laptop", MountID: "work"}
			caps := edge.Capabilities{Read: true, Exec: scenario != "read-only"}
			model := scriptModel{next: func(_ context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
				if req.Messages[len(req.Messages)-1].Role != api.User {
					return finish(emit)
				}
				offered := slices.ContainsFunc(req.Tools, func(d providers.ToolDefinition) bool { return d.Name == tool })
				if offered != caps.Exec {
					t.Fatalf("offered exec=%t, mount allows exec=%t", offered, caps.Exec)
				}
				if !offered {
					return finish(emit)
				}
				return batch(emit, call("shell-free", tool, args))
			}}
			var approved string
			dispatched := 0
			h, err := New(Config{Store: db, Durable: &controlledRuns{RunStore: db}, Agents: agents,
				EdgeBinding:      func(context.Context, api.Scope, string) (edge.Target, error) { return target, nil },
				EdgeCapabilities: func(context.Context, api.Scope, edge.Target) (edge.Capabilities, error) { return caps, nil },
				EdgeDispatch: func(ctx context.Context, o api.Scope, q edge.Request) (edge.Response, error) {
					dispatched++
					run, err := db.GetRun(ctx, o, q.RunID)
					if err != nil || approved == "" || q.ApprovalID != approved || VerifyEdgeExecutionApproval(run, q) != nil {
						t.Fatalf("missing durable approval for dispatch: %v", err)
					}
					for _, change := range []func(*edge.Request){
						func(q *edge.Request) { q.Argv = []string{"go", "env"} },
						func(q *edge.Request) { q.Cwd = "elsewhere" },
						func(q *edge.Request) { q.TimeoutSeconds++ },
						func(q *edge.Request) { q.MountID = "other" },
						func(q *edge.Request) { q.ToolCallID = "other" },
						func(q *edge.Request) { q.LeaseEpoch++ },
						func(q *edge.Request) { q.ApprovalID = "" },
					} {
						tampered := q
						change(&tampered)
						if !errors.Is(VerifyEdgeExecutionApproval(run, tampered), api.ErrForbidden) {
							t.Fatal("accepted modified dispatch")
						}
					}
					if scenario == "uncertain" {
						return edge.Response{}, errors.New("device reply lost")
					}
					return edge.Response{Stdout: []byte("go version fixture")}, nil
				},
				Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil }})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(h.Close)
			if _, err := h.SubmitRun(ctx, owner, session.ID, "version", TurnInput{Text: "Show the Go version"}); err != nil {
				t.Fatal(err)
			}
			first, err := untilCodeStops(t, h, claimStepTest(t, db, "first"))
			if err != nil || dispatched != 0 {
				t.Fatalf("dispatch before approval: %d, %v", dispatched, err)
			}
			if scenario == "read-only" {
				if first.Status != store.RunCompleted {
					t.Fatal(first.Status)
				}
				return
			}
			prompt := first.Interaction
			if first.Status != store.RunWaitingApproval || prompt == nil || prompt.ToolName != tool ||
				!slices.Equal(prompt.AllowedDecisions, []string{store.Approve, store.Reject}) || !store.SameToolArguments(prompt.ProposedArgs, json.RawMessage(args)) {
				t.Fatalf("wrong approval: %+v", prompt)
			}
			d := interactiveDecision(first, store.ModifyAndApprove)
			d.ModifiedArgs = json.RawMessage(`{"argv":["go","env"],"cwd":"."}`)
			if _, err := db.DecideInteraction(ctx, owner, first.ID, d); !errors.Is(err, api.ErrConflict) {
				t.Fatalf("approved a different command: %v", err)
			}
			d = interactiveDecision(first, store.Approve)
			approved = prompt.InteractionID
			if scenario == "rejected" {
				d.Decision = store.Reject
			}
			if _, err := db.DecideInteraction(ctx, owner, first.ID, d); err != nil {
				t.Fatal(err)
			}
			if scenario == "revoked" {
				caps.Exec = false
			}
			completed, err := untilCodeStops(t, h, claimStepTest(t, db, "second"))
			if scenario == "uncertain" {
				prompt := completed.Interaction
				if err != nil || completed.Status != store.RunWaitingApproval || prompt == nil || prompt.RiskReason != reconciliationRequired ||
					!slices.Equal(prompt.AllowedDecisions, []string{store.Reject}) || dispatched != 1 {
					t.Fatal("uncertain exec was not parked for reconciliation", completed.Status, err)
				}
			} else if scenario == "approved" {
				if err != nil || completed.Status != store.RunCompleted || dispatched != 1 {
					t.Fatalf("status=%s calls=%d err=%v", completed.Status, dispatched, err)
				}
			} else if dispatched != 0 {
				t.Fatal("denied command was dispatched")
			}
		})
	}
}

func TestEdgeToolsIntersectAdmittedAndCurrentMount(t *testing.T) {
	owner := api.Scope{TenantID: "t", UserID: "u"}
	target := edge.Target{DeviceID: "d", MountID: "m"}
	s := harness.Session{Owner: owner, ID: "session", AgentID: "editor", AgentVersion: 1}
	p := HarnessProfile{AgentID: s.AgentID, AgentVersion: 1, ComputerAccess: true, SandboxPolicy: registry.ClientEdge}
	for _, d := range builtins.EdgeDefinitions() {
		p.ToolNames = append(p.ToolNames, d.Name)
	}
	all := edge.Capabilities{Read: true, Write: true, Exec: true, PreviewPorts: []int{5173}}
	current := all
	h := &DynamicHarness{interactive: true, cfg: Config{
		EdgeBinding:      func(context.Context, api.Scope, string) (edge.Target, error) { return target, nil },
		EdgeCapabilities: func(context.Context, api.Scope, edge.Target) (edge.Capabilities, error) { return current, nil },
		EdgeDispatch: func(_ context.Context, _ api.Scope, q edge.Request) (edge.Response, error) {
			if q.Operation == edge.Preview {
				return edge.Response{}, nil
			}
			return edge.Response{Checkpoint: &edge.SnapshotCheckpoint{ID: "checkpoint", TargetKind: "CLIENT_EDGE", TargetID: q.MountID, Kind: "PRE_MUTATION", ManifestDigest: strings.Repeat("a", 64), SessionID: q.SessionID, RunID: q.RunID}}, nil
		},
	}}
	r := edgeRunContext{Target: target, Capabilities: all, Owner: owner, SessionID: s.ID, RunID: "run", Epoch: 1}
	active := func() context.Context { return context.WithValue(t.Context(), edgeRunKey{}, r) }
	operations := []providers.ToolCall{
		call("w", "edge_write_file", `{"path":"src/main.go","content":"package main"}`),
		call("d", "edge_delete_file", `{"path":"src/main.go"}`),
		call("x", "edge_exec_command", `{"argv":["go","version"],"cwd":"."}`),
		call("p", "edge_expose_port", `{"port":5173,"label":"Workbench"}`),
	}
	for _, c := range operations {
		if err := h.checkEdgeBinding(active(), s, p, c); err != nil {
			t.Fatal(c.Name, err)
		}
		r.Capabilities = edge.Capabilities{Read: true}
		if err := h.checkEdgeBinding(active(), s, p, c); !errors.Is(err, api.ErrForbidden) {
			t.Fatalf("%s picked up a newly granted capability: %v", c.Name, err)
		}
		r.Capabilities = all
		current = edge.Capabilities{Read: true}
		if err := h.checkEdgeBinding(active(), s, p, c); !errors.Is(err, api.ErrForbidden) {
			t.Fatalf("%s retained a revoked capability: %v", c.Name, err)
		}
		current = all
		if c.Name == "edge_exec_command" {
			if _, err := h.invokeEdge(active(), s, p, c); !errors.Is(err, api.ErrForbidden) {
				t.Fatalf("direct unapproved exec: %v", err)
			}
			continue
		}
		raw, err := h.invokeEdge(active(), s, p, c)
		if err != nil {
			t.Fatal(c.Name, err)
		}
		if c.Name == "edge_expose_port" {
			bound := &edgeRunTarget{Target: target, Capabilities: all, AgentID: s.AgentID, AgentVersion: s.AgentVersion}
			e, err := edgePreviewEvent(s, p, bound, c.ID, raw)
			if err != nil || e.Type != "agent.preview.ready" || e.MountID != target.MountID || e.Port != 5173 {
				t.Fatal("missing authorized preview receipt", err)
			}
			bound.MountID = "other"
			if _, err := edgePreviewEvent(s, p, bound, c.ID, raw); !errors.Is(err, api.ErrForbidden) {
				t.Fatal("preview receipt crossed mounts", err)
			}
		} else {
			var result edge.Response
			if err := json.Unmarshal(raw, &result); err != nil || result.Checkpoint == nil || result.Checkpoint.ID != "checkpoint" {
				t.Fatal("missing restore checkpoint in tool response", err)
			}
		}
	}
	for _, c := range []providers.ToolCall{
		call("w", "edge_write_file", `{"path":".git/config","content":"bad"}`),
		call("p", "edge_expose_port", `{"port":3000}`),
	} {
		if err := h.checkEdgeBinding(active(), s, p, c); !errors.Is(err, api.ErrForbidden) {
			t.Fatal(c.Name, err)
		}
	}
	vm := h.bindOrdinary(s, p, builtins.EdgeDefinitions())
	for _, name := range []string{"edge_exec_command", "edge_expose_port"} {
		if _, ok := vm[name]; ok {
			t.Fatalf("direct-only tool leaked into Code Mode: %s", name)
		}
	}
}

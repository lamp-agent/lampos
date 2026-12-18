package evalhost

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

type observedDesktop struct {
	actions []hands.EvalActionRequest
	probes  []hands.ProbeRequest
}

type desktopProposal struct {
	providers.Loopback
	advertised bool
	result     string
}

func (m *desktopProposal) Stream(_ context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	last := req.Messages[len(req.Messages)-1]
	if last.Role == api.Tool {
		m.result = last.Parts[0].Text
		return emit(providers.ChatDelta{Text: "done", FinishReason: "stop"})
	}
	m.advertised = slices.ContainsFunc(req.Tools, func(d providers.ToolDefinition) bool { return d.Name == "computer_browser_type" })
	return emit(providers.ChatDelta{ToolCalls: []providers.ToolCall{{Name: "computer_browser_type", ID: "proposal", Arguments: `{"selector":"#field","text":"ok"}`}}, FinishReason: "tool_calls"})
}

func TestEvalDesktopModelNeedsCurrentAgentAndRequestGrants(t *testing.T) {
	deny := false
	for _, tc := range []struct {
		name, sandbox string
		tools         []string
		override      *bool
		allowed       bool
	}{
		{"personal", registry.PersonalComputer, []string{"computer_browser_type"}, nil, true},
		{"ephemeral", registry.EphemeralOnly, []string{"computer_browser_type"}, nil, false},
		{"ungranted", registry.PersonalComputer, []string{"computer_terminal"}, nil, false},
		{"request-off", registry.PersonalComputer, []string{"computer_browser_type"}, &deny, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			repo := store.NewMemory()
			agents := repo.AgentRegistry()
			owner := api.Scope{TenantID: "trial", UserID: "actor"}
			if _, err := agents.Create(ctx, owner, registry.Definition{ID: "candidate", Archetype: registry.TaskSpecialist}, registry.Version{SystemPrompt: "operate workspace", SandboxPolicy: tc.sandbox, ToolPolicy: registry.ToolPolicy{AllowedTools: tc.tools}}); err != nil {
				t.Fatal(err)
			}
			if _, err := agents.Install(ctx, owner, "candidate", registry.InstallOptions{}); err != nil {
				t.Fatal(err)
			}
			s, err := repo.OpenAgentSession(ctx, owner, "candidate", "trial")
			if err != nil {
				t.Fatal(err)
			}
			w, m := &observedDesktop{}, &desktopProposal{}
			h, err := engine.New(engine.Config{Store: repo, Agents: agents, Tools: newEvalDesktopTools(s, w, evalDesktopToolNames()), Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return m, nil }})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(h.Close)
			if err = h.RunTurn(ctx, owner, s.ID, engine.TurnInput{Text: "type into the field", Overrides: engine.RunOverrides{ComputerAccess: tc.override}}, nil); err != nil {
				t.Fatal(err)
			}
			if tc.allowed != m.advertised || tc.allowed != (len(w.actions) == 1) || (!tc.allowed && !strings.Contains(m.result, api.ErrUnauthorizedForAgent.Error())) {
				t.Fatal(m, w)
			}
		})
	}
}

func (w *observedDesktop) Action(_ context.Context, a hands.EvalActionRequest) error {
	w.actions = append(w.actions, a)
	return nil
}
func (w *observedDesktop) Read(_ context.Context, q hands.ProbeRequest) (hands.ProbeResult, error) {
	w.probes = append(w.probes, q)
	return hands.ProbeResult{Exists: true, Value: "observed"}, nil
}

func TestEvalDesktopToolGrantsAndTranslation(t *testing.T) {
	s := harness.Session{Owner: api.Scope{TenantID: "t", UserID: "u"}, ID: "session", DotID: "dot", AgentID: "desk", AgentVersion: 2}
	ctx := harness.WithToolSession(t.Context(), s)
	w := &observedDesktop{}
	tools := newEvalDesktopTools(s, w, evalDesktopToolNames())
	invoke := func(ctx context.Context, owner api.Scope, name, args string) error {
		_, err := tools.Invoke(ctx, owner, providers.ToolCall{ID: "id", Name: name, Arguments: args})
		return err
	}
	for _, tc := range []struct{ name, args string }{
		{"computer_exec", `{"command":"write_file","args":["a/b.txt","text"]}`},
		{"computer_exec", `{"command":"rename_directory","args":["Desktop/old","Desktop/new"]}`},
		{"computer_terminal", `{"command":"read_file","path":"a/b.txt"}`},
		{"computer_terminal", `{"command":"directory_exists","path":"Desktop/new"}`},
		{"computer_browser_snapshot", `{"selector":"#result"}`},
		{"computer_browser_click", `{"selector":"button"}`},
		{"computer_browser_type", `{"selector":"#field","text":"ok"}`},
	} {
		if err := invoke(ctx, s.Owner, tc.name, tc.args); err != nil {
			t.Fatal(tc, err)
		}
	}
	base := hands.EvalActionRequest{AgentID: s.AgentID, AgentVersion: s.AgentVersion}
	a, b, c, d := base, base, base, base
	a.Action, a.Path, a.Text = "write_file", "a/b.txt", "text"
	b.Action, b.Path, b.Destination = "rename_directory", "Desktop/old", "Desktop/new"
	c.Action, c.Selector = "click", "button"
	d.Action, d.Selector, d.Text = "type", "#field", "ok"
	if !slices.Equal(w.actions, []hands.EvalActionRequest{a, b, c, d}) {
		t.Fatal(w.actions)
	}
	if !slices.Equal(w.probes, []hands.ProbeRequest{
		{Kind: "file_text", Path: "a/b.txt", AgentID: s.AgentID, AgentVersion: 2},
		{Kind: "directory_exists", Path: "Desktop/new", AgentID: s.AgentID, AgentVersion: 2},
		{Kind: "dom_text", Selector: "#result", AgentID: s.AgentID, AgentVersion: 2},
	}) {
		t.Fatal(w.probes)
	}
	for _, tc := range []struct{ name, args string }{
		{"computer_exec", `{"command":"sh","args":["a","b"]}`},
		{"computer_exec", `{"command":"write_file","args":["../secrets","x"]}`},
		{"computer_exec", `{"command":"rename_directory","args":["a","a/b"]}`},
		{"computer_browser_click", `{"selector":"#foo","run_id":"other"}`},
		{"computer_browser_type", `{"selector":"#foo"}`},
		{"computer_terminal", `{"command":"read_file","path":"/etc/passwd"}`},
	} {
		if err := invoke(ctx, s.Owner, tc.name, tc.args); !errors.Is(err, api.ErrInvalid) {
			t.Fatal(tc, err)
		}
	}
	for _, change := range []func(*harness.Session){
		func(x *harness.Session) { x.ID = "other" },
		func(x *harness.Session) { x.Owner.TenantID = "other" },
		func(x *harness.Session) { x.AgentID = "other" },
		func(x *harness.Session) { x.AgentVersion++ },
	} {
		other := s
		change(&other)
		if err := invoke(harness.WithToolSession(t.Context(), other), other.Owner, "computer_browser_click", `{"selector":"button"}`); !errors.Is(err, api.ErrForbidden) {
			t.Fatal(err)
		}
	}
	tools = newEvalDesktopTools(s, w, []string{"computer_terminal"})
	defs, err := tools.List(ctx, s.Owner)
	if err != nil || len(defs) != 1 || defs[0].Name != "computer_terminal" {
		t.Fatal(defs, err)
	}
	if err = invoke(ctx, s.Owner, "computer_exec", `{"command":"write_file","args":["a","b"]}`); !errors.Is(err, api.ErrUnauthorizedForAgent) {
		t.Fatal(err)
	}
	if err = invoke(t.Context(), s.Owner, "computer_terminal", `{"command":"read_file","path":"a"}`); !errors.Is(err, api.ErrUnauthorizedForAgent) {
		t.Fatal(err)
	}
	if len(w.actions) != 4 || len(w.probes) != 3 {
		t.Fatal(w.actions, w.probes)
	}
}

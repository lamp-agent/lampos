package evalhost

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/gateway"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

type observedTrialDesktop struct{ writes int }

func (w *observedTrialDesktop) Action(context.Context, hands.EvalActionRequest) error {
	w.writes++
	return nil
}
func (w *observedTrialDesktop) Read(context.Context, hands.ProbeRequest) (hands.ProbeResult, error) {
	return hands.ProbeResult{}, nil
}

type writeDesktopFixture struct{ providers.Loopback }

func (writeDesktopFixture) Stream(ctx context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if r.Messages[len(r.Messages)-1].Role == api.Tool {
		return emit(providers.ChatDelta{Text: "Finished.", FinishReason: "stop"})
	}
	return emit(providers.ChatDelta{ToolCalls: []providers.ToolCall{{Name: "computer_exec", ID: "write", Arguments: `{"command":"write_file","args":["notes.txt","test"]}`}}, FinishReason: "tool_calls"})
}

func TestOSWorldRechecksGrantAfterWorkspaceSetup(t *testing.T) {
	ctx := t.Context()
	env, err := OpenEvalEnvironment(ctx, "", "hermetic")
	if err != nil {
		t.Fatal(err)
	}
	defer env.Close()
	catalog := store.NewMemory().AgentRegistry()
	owner := api.Scope{TenantID: "source", UserID: "creator"}
	id := "desk-revoked"
	version := registry.Version{SystemPrompt: "Use the declared workspace.", SandboxPolicy: registry.PersonalComputer, ToolPolicy: registry.ToolPolicy{AllowedTools: []string{"computer_exec"}}}
	if _, err = catalog.Create(ctx, owner, registry.Definition{ID: id, Visibility: registry.Private, Archetype: registry.TaskSpecialist}, version); err != nil {
		t.Fatal(err)
	}
	target, err := env.SelectCatalogAgent(ctx, catalog, owner, id, 1)
	if err != nil {
		t.Fatal(err)
	}
	driver := env.Native().WithChatFixture("tool-candidate", writeDesktopFixture{})
	ws := new(observedTrialDesktop)
	var grant eval.DesktopBinding
	prepare := func(ctx context.Context, b eval.DesktopBinding) (eval.DesktopWorkspace, error) {
		grant = b
		if b.AgentTarget != target || b.Owner == owner || b.SessionID == "" || b.DotID == "" || len(b.Tools) != 1 || b.Tools[0] != "computer_exec" {
			t.Fatal("overbroad trial binding", b.Tools)
		}
		if err := b.CheckCurrent(ctx); err != nil {
			t.Fatal(err)
		}
		version.SandboxPolicy = registry.NoSandbox
		_, err := catalog.Publish(ctx, owner, id, version, 1)
		return ws, err
	}
	_, err = driver.RunDesktop(ctx, eval.EpisodeRequest{AgentTarget: target}, "Write a note.", nil, prepare)
	if !errors.Is(err, api.ErrConflict) || grant.CheckCurrent == nil || ws.writes != 0 {
		t.Fatal("revoked agent reached the workspace", ws.writes, err)
	}
	if !errors.Is(grant.CheckCurrent(ctx), api.ErrConflict) {
		t.Fatal("stale grant accepted")
	}
}

func TestOSWorldRejectsModelOutsideAgentRoleBeforeSetup(t *testing.T) {
	env, err := OpenEvalEnvironment(t.Context(), "", "hermetic")
	if err != nil {
		t.Fatal(err)
	}
	defer env.Close()
	t.Setenv("LAMP_EVAL_AGENT_DSN", "")
	target, err := env.SelectAgent(t.Context(), "computer-operator", 0)
	if err != nil {
		t.Fatal(err)
	}
	run := env.Native().WithChatFixture("approved-model", writeDesktopFixture{})
	req := eval.EpisodeRequest{AgentTarget: target, Variant: eval.Variant{Model: "another-model"}}
	_, err = run.RunDesktop(t.Context(), req, "Write a note.", nil, func(context.Context, eval.DesktopBinding) (eval.DesktopWorkspace, error) {
		t.Fatal("prepared workspace for unauthorized model")
		return nil, nil
	})
	if err == nil {
		t.Fatal("arbitrary model accepted")
	}
}

func TestOSWorldUsesConfiguredModelRole(t *testing.T) {
	env, err := OpenEvalEnvironment(t.Context(), "", "hermetic")
	if err != nil {
		t.Fatal(err)
	}
	defer env.Close()
	catalog := store.NewMemory().AgentRegistry()
	owner := api.Scope{TenantID: "models", UserID: "tester"}
	target, err := env.SelectCatalogAgent(t.Context(), catalog, owner, "computer-operator", 0)
	if err != nil {
		t.Fatal(err)
	}
	var roles []providers.Role
	env.Native().Options.Chat = func(_ context.Context, role providers.Role) (providers.ChatProvider, error) {
		roles = append(roles, role)
		return writeDesktopFixture{}, nil
	}
	env.Native().Options.ModelForRole = func(role providers.Role) string {
		if role == providers.Worker {
			return "worker-model"
		}
		return "companion-model"
	}
	req := eval.EpisodeRequest{AgentTarget: target, Variant: eval.Variant{Model: "worker-model"}}
	workspace := new(observedTrialDesktop)
	result, err := env.Native().RunDesktop(t.Context(), req, "Use the workspace.", nil, func(_ context.Context, b eval.DesktopBinding) (eval.DesktopWorkspace, error) { return workspace, nil })
	if err != nil || workspace.writes != 1 || result.Model != "worker-model" || len(roles) == 0 {
		t.Fatal(result.Model, roles, workspace.writes, err)
	}
	for _, role := range roles {
		if role != providers.Worker {
			t.Fatal("unauthorized model role", role)
		}
	}
}

func TestOSWorldHonorsOperatorDesktopCeiling(t *testing.T) {
	env, err := OpenEvalEnvironment(t.Context(), "", "hermetic")
	if err != nil {
		t.Fatal(err)
	}
	defer env.Close()
	catalog := store.NewMemory().AgentRegistry()
	target, err := env.SelectCatalogAgent(t.Context(), catalog, api.Scope{TenantID: "deploy", UserID: "operator"}, "computer-operator", 0)
	if err != nil {
		t.Fatal(err)
	}
	no := false
	for _, policy := range []gateway.ProfileSettings{{Computer: &no}, {Tools: []string{}}, {ModelRole: providers.DotChat}} {
		driver := env.Native().WithChatFixture("approved", writeDesktopFixture{})
		driver.Options.Profiles.Worker = policy
		_, err := driver.RunDesktop(t.Context(), eval.EpisodeRequest{AgentTarget: target}, "Write a file.", nil, func(context.Context, eval.DesktopBinding) (eval.DesktopWorkspace, error) {
			t.Fatal("workspace prepared beyond deployment grants")
			return nil, nil
		})
		if !errors.Is(err, api.ErrUnauthorizedForAgent) {
			t.Fatal("deployment ceiling was not enforced", policy, err)
		}
	}
}

type isolatedTrialDesktop struct {
	observedTrialDesktop
	operations []string
}

func (*isolatedTrialDesktop) DesktopEgressIsolated() bool { return true }

func (w *isolatedTrialDesktop) Computer(_ context.Context, q hands.DesktopRequest) (json.RawMessage, error) {
	w.operations = append(w.operations, q.Action)
	if q.Action == hands.DesktopSnapshotAction {
		return json.RawMessage(`{"mime_type":"image/png","data":"iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGNwSOgHAAITATAtHdvvAAAAAElFTkSuQmCC","width":1,"height":1,"screen_width":800,"screen_height":600}`), nil
	}
	return json.RawMessage(`{"ok":true}`), nil
}

type desktopImageFixture struct {
	providers.Loopback
	step     int
	sawImage bool
}

func (m *desktopImageFixture) Stream(_ context.Context, q providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	m.step++
	switch m.step {
	case 1:
		return emit(providers.ChatDelta{ToolCalls: []providers.ToolCall{{Name: "computer_desktop_snapshot", ID: "observe", Arguments: `{"include_accessibility":true}`}}, FinishReason: "tool_calls"})
	case 2:
		for _, msg := range q.Messages {
			if msg.UntrustedSource == "computer_desktop_snapshot" && slices.ContainsFunc(msg.Parts, func(part providers.Part) bool { return strings.HasPrefix(part.ImageURL, "data:image/png;base64,") }) {
				m.sawImage = true
			}
		}
		return emit(providers.ChatDelta{ToolCalls: []providers.ToolCall{{Name: "computer_desktop_action", ID: "click", Arguments: `{"action":"click","x":10,"y":30}`}}, FinishReason: "tool_calls"})
	default:
		return emit(providers.ChatDelta{Text: "Finished.", FinishReason: "stop"})
	}
}

func TestOSWorldProjectsTaintedScreenshotBeforeIsolatedAction(t *testing.T) {
	ctx := t.Context()
	env, err := OpenEvalEnvironment(ctx, "", "hermetic")
	if err != nil {
		t.Fatal(err)
	}
	defer env.Close()
	catalog := store.NewMemory().AgentRegistry()
	owner := api.Scope{TenantID: "osworld", UserID: "candidate"}
	const agent = "desktop-vision"
	version := registry.Version{SystemPrompt: "Operate the isolated workspace.", SandboxPolicy: registry.PersonalComputer,
		ToolPolicy: registry.ToolPolicy{AllowedTools: []string{"computer_desktop_snapshot", "computer_desktop_action"}}, IFCPolicy: api.IFCAuditOnly}
	if _, err := catalog.Create(ctx, owner, registry.Definition{ID: agent, Visibility: registry.Private, Archetype: registry.TaskSpecialist}, version); err != nil {
		t.Fatal(err)
	}
	target, err := env.SelectCatalogAgent(ctx, catalog, owner, agent, 1)
	if err != nil {
		t.Fatal(err)
	}
	workspace, model := new(isolatedTrialDesktop), new(desktopImageFixture)
	driver := env.Native().WithChatFixture("desktop-vision", model)
	_, err = driver.RunDesktop(ctx, eval.EpisodeRequest{AgentTarget: target}, "Inspect the desktop and click the document.", nil,
		func(context.Context, eval.DesktopBinding) (eval.DesktopWorkspace, error) { return workspace, nil })
	if err != nil || !model.sawImage || !slices.Equal(workspace.operations, []string{hands.DesktopSnapshotAction, hands.DesktopInputAction}) {
		t.Fatal(model.sawImage, workspace.operations, err)
	}
}

package browserflowtest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	flow "github.com/lamp-agent/lampos/api/browserflow"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/computer/guestd"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/harness/skills"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

// A manual worker advances only the run submitted by this test. All claims,
// interaction decisions, tool checkpoints and lease fences use PostgreSQL.
type manual struct{ *store.Postgres }

func (*manual) ClaimRun(context.Context, string, time.Duration) (*store.Run, error) { return nil, nil }

var browserTools = []string{"computer_browser_navigate", "computer_browser_type", "computer_browser_click", "computer_browser_snapshot", "computer_browser_extract"}

// Replace only the host allocator. Installation, execution, tab binding and
// recording all go through the authenticated guestd client.
type desktop struct {
	guest   *guestd.Client
	cas     *skillbundle.Memory
	jobs    []guestd.JobReceipt
	actions []string
}

func (d *desktop) List(context.Context, api.Scope) ([]providers.ToolDefinition, error) {
	var defs []providers.ToolDefinition
	for _, name := range browserTools {
		defs = append(defs, providers.ToolDefinition{Name: name, Description: name, Parameters: json.RawMessage(`{"type":"object"}`), UntrustedOutput: true})
	}
	return defs, nil
}

func (d *desktop) SideEffect(_ context.Context, _ api.Scope, name string) (api.SideEffectClass, error) {
	if name == "computer_browser_extract" || name == "computer_browser_snapshot" {
		return api.ReadOnly, nil
	}
	return api.Idempotent, nil
}

func (d *desktop) browser(ctx context.Context, owner api.Scope, sid, key string, c providers.ToolCall) (wire.DesktopResult, error) {
	session, err := harness.ToolSession(ctx, owner)
	if err != nil || session.ID != sid || sid == "" || key == "" {
		return wire.DesktopResult{}, api.ErrForbidden
	}
	var arg struct{ URL, Text, Selector string }
	if err = json.Unmarshal([]byte(c.Arguments), &arg); err != nil {
		return wire.DesktopResult{}, err
	}
	q := wire.DesktopRequest{SessionID: sid, AgentID: session.AgentID, AgentVersion: session.AgentVersion, RunID: harness.ToolRunID(ctx), OperationID: key, Action: strings.TrimPrefix(c.Name, "computer_browser_"), URL: arg.URL, Text: arg.Text, Selector: arg.Selector}
	d.actions = append(d.actions, q.Action)
	out, err := d.guest.BrowserAction(ctx, q)
	if err != nil {
		return out, fmt.Errorf("guest browser %s: %w", q.Action, err)
	}
	if err = q.ValidateTrace(out.Trace); err != nil {
		return out, err
	}
	return out, nil
}
func (d *desktop) Invoke(ctx context.Context, o api.Scope, c providers.ToolCall) (json.RawMessage, error) {
	s, err := harness.ToolSession(ctx, o)
	if err != nil {
		return nil, err
	}
	out, err := d.browser(ctx, o, s.ID, api.ToolIdempotencyKeyFromContext(ctx), c)
	if err == nil && out.Trace != nil {
		harness.ReportBrowserAction(ctx, *out.Trace)
	}
	return out.Data, err
}
func (d *desktop) StartToolJob(ctx context.Context, o api.Scope, sid, key string, c providers.ToolCall) (wire.JobReceipt, error) {
	out, err := d.browser(ctx, o, sid, key, c)
	if err != nil {
		return wire.JobReceipt{}, err
	}
	return wire.JobReceipt{ID: key, Status: wire.JobSucceeded, Action: strings.TrimPrefix(c.Name, "computer_browser_"), Data: out.Data, Trace: out.Trace, Lane: wire.PersonalLane}, nil
}
func (d *desktop) StartSkillJob(ctx context.Context, o api.Scope, sid, key string, q skills.ScriptRequest) (wire.JobReceipt, error) {
	s, err := harness.ToolSession(ctx, o)
	if err != nil || s.ID != sid || !q.BrowserWorkflow || q.Sandbox != wire.PersonalLane || q.Path != flow.ScriptPath || len(q.Args)+len(q.Env) != 0 {
		return wire.JobReceipt{}, api.ErrForbidden
	}
	src, err := d.cas.OpenBundle(ctx, q.BundleDigest)
	if err != nil {
		return wire.JobReceipt{}, err
	}
	defer src.Close()
	if err = d.guest.EnsureSkillBundle(ctx, q.BundleDigest, src); err != nil {
		return wire.JobReceipt{}, err
	}
	job, err := d.guest.ExecCommand(ctx, guestd.ExecRequest{Key: key, RunID: harness.ToolRunID(ctx), OperationID: key, AgentID: s.AgentID, AgentVersion: s.AgentVersion, SessionID: sid,
		BrowserWorkflow: true, TargetDomains: q.TargetDomains, Skill: &guestd.BundleCommand{Name: q.Skill, Digest: q.BundleDigest, Path: q.Path}, Stdin: q.Stdin, TimeoutMS: 30000}, nil)
	if err != nil {
		return wire.JobReceipt{}, err
	}
	d.jobs = append(d.jobs, job)
	if job.ExitCode == nil || job.Workflow == nil {
		return wire.JobReceipt{}, fmt.Errorf("%w: missing guest workflow receipt, status %s", api.ErrInvalid, job.Status)
	}
	return wire.JobReceipt{ID: job.ID, AgentID: s.AgentID, AgentVersion: s.AgentVersion, Status: job.Status, Action: "script", Path: q.Path, Skill: q.Skill,
		BundleDigest: q.BundleDigest, Lane: q.Sandbox, SourceHash: wire.BundleScriptFingerprint(q.BundleDigest, q.Path), BrowserWorkflow: true,
		Result: &wire.Result{ExitCode: *job.ExitCode, Workflow: job.Workflow}}, nil
}
func (*desktop) PollToolJob(context.Context, api.Scope, string, string, providers.ToolCall) (wire.JobReceipt, error) {
	return wire.JobReceipt{}, errors.New("unexpected browser poll")
}
func (*desktop) GetSkillJob(context.Context, api.Scope, string, string) (wire.JobReceipt, error) {
	return wire.JobReceipt{}, errors.New("unexpected skill poll")
}
func (*desktop) RunSkillScript(context.Context, api.Scope, skills.ScriptRequest) (json.RawMessage, error) {
	return nil, errors.New("non-journaled script dispatch")
}

// Offline fixture. A recovery call is only issued when the model actually
// receives a drift receipt and can locate the replacement on the current tab.
type planner struct {
	providers.Loopback
	portal, quarter, skill string
	last                   providers.ToolCall
	turns                  int
	drift                  bool
}

func (m *planner) Complete(context.Context, providers.ChatRequest) (providers.ChatResult, error) {
	return providers.ChatResult{}, errors.New("unexpected non-streamed model call")
}

func (m *planner) Stream(ctx context.Context, q providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	for _, msg := range q.Messages {
		for _, part := range msg.Parts {
			if part.ImageURL != "" {
				return errors.New("unexpected visual model input")
			}
		}
	}
	m.turns++
	send := func(name, args string) error {
		if !slices.ContainsFunc(q.Tools, func(d providers.ToolDefinition) bool { return d.Name == name }) {
			return fmt.Errorf("tool unavailable: %s", name)
		}
		m.last = providers.ToolCall{Name: name, Arguments: args, ID: fmt.Sprintf("turn-%d", m.turns)}
		return emit(providers.ChatDelta{FinishReason: "tool_calls", ToolCalls: []providers.ToolCall{m.last}, Usage: &providers.Usage{InputTokens: 110, OutputTokens: 12}})
	}
	finish := func() error {
		return emit(providers.ChatDelta{Text: "Report ready.", FinishReason: "stop", Usage: &providers.Usage{InputTokens: 125, OutputTokens: 6}})
	}
	msg := q.Messages[len(q.Messages)-1]
	if m.turns == 1 {
		if msg.Role != api.User {
			return errors.New("missing owner request")
		}
		if m.skill == "" {
			return send("computer_browser_navigate", fmt.Sprintf(`{"url":%q}`, m.portal))
		}
		return send("run_skill_script", fmt.Sprintf(`{"skill":%q,"script":%q,"stdin":{"quarter":%q}}`, m.skill, flow.ScriptPath, m.quarter))
	}
	if msg.Role != api.Tool || msg.ToolCallID != m.last.ID || len(msg.Parts) != 1 {
		return fmt.Errorf("missing tool receipt after %s", m.last.Name)
	}
	raw := msg.Parts[0].Text
	if strings.Contains(raw, `"status":"ERROR"`) {
		return fmt.Errorf("%s returned a tool error", m.last.Name)
	}
	switch m.last.Name {
	case "run_skill_script":
		state := ifc.Snapshot(ctx)
		tag := "lamp_untrusted_data_" + state.BoundaryNonce
		body, open := strings.CutPrefix(raw, "<"+tag+" source=\"run_skill_script\">\n")
		body, close := strings.CutSuffix(body, "\n</"+tag+">")
		if !open || !close || !state.IsTainted || msg.TrustLevel != api.UntrustedExternal {
			return errors.New("workflow result missing IFC boundary")
		}
		var result struct {
			Status       string `json:"status"`
			Completed    int    `json:"completed_steps"`
			Failed       int    `json:"failed_step"`
			CurrentURL   string `json:"current_url"`
			Instructions string `json:"instructions"`
		}
		if err := json.Unmarshal([]byte(body), &result); err != nil {
			return err
		}
		if result.Status == "FALLBACK_TO_INTERACTIVE_BROWSER" && result.Failed == 3 && result.Completed == 2 && result.CurrentURL == m.portal && result.Instructions != "" {
			m.drift = true
			return send("computer_browser_snapshot", "{}")
		}
		if result.Status == "COMPLETED" && result.Completed == 5 && result.Failed == 0 {
			return finish()
		}
		return errors.New("unexpected workflow result")
	case "computer_browser_navigate":
		return send("computer_browser_type", fmt.Sprintf(`{"selector":"#quarter","text":%q}`, m.quarter))
	case "computer_browser_type":
		return send("computer_browser_click", `{"selector":"#export"}`)
	case "computer_browser_snapshot":
		if !m.drift || !strings.Contains(raw, "Prepare download") {
			return errors.New("lost original page on drift")
		}
		return send("computer_browser_click", `{"selector":"#prepare"}`)
	case "computer_browser_click":
		if !strings.Contains(m.last.Arguments, "#confirm") {
			return send("computer_browser_click", `{"selector":"#confirm"}`)
		}
		return send("computer_browser_extract", `{"selector":"#result"}`)
	case "computer_browser_extract":
		if strings.Contains(raw, "Ready") {
			return finish()
		}
	}
	return errors.New("unrecognized browser result")
}

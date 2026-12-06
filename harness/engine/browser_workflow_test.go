package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/browserflow"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/harness/skills"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

const browserScriptArgs = `{"skill":"report","script":"scripts/replay_workflow.py","stdin":{"quarter":"2026-Q4"}}`

func reportManifest() browserflow.Manifest {
	m := browserflow.Manifest{Name: "report", SkillKind: browserflow.Kind, TargetDomains: []string{"portal.example"}, FallbackOnDrift: true,
		InputSchema:  json.RawMessage(`{"type":"object","additionalProperties":false,"required":["quarter"],"properties":{"quarter":{"type":"string","format":"quarter"}}}`),
		SourceTokens: 1400, SourceDurationMS: 3000,
		Steps: []browserflow.Step{
			{Action: "navigate", URL: "https://portal.example/reports"},
			{Action: "fill", Selector: browserflow.SelectorBundle{ID: "period"}, Parameter: "quarter"},
			{Action: "click", Selector: browserflow.SelectorBundle{ID: "generate"}},
			{Action: "extract", Selector: browserflow.SelectorBundle{ID: "report"}},
		}}
	for i := range m.Steps {
		m.Steps[i].PostCondition = browserflow.PostCondition{Status: 200}
		m.SourceTraceIDs = append(m.SourceTraceIDs, fmt.Sprintf("%064x", i+1))
	}
	return m
}

type reportBrowser struct {
	session                 harness.Session
	outcome, digest, tabRun string
	starts, resumes, polls  int
	pending                 hands.JobReceipt
}

func (*reportBrowser) List(context.Context, api.Scope) ([]providers.ToolDefinition, error) {
	var defs []providers.ToolDefinition
	for _, s := range reportManifest().Steps {
		name := browserTool(s.Action)
		defs = append(defs, providers.ToolDefinition{Name: name, Description: name, Parameters: json.RawMessage(`{"type":"object"}`)})
	}
	return defs, nil
}
func (*reportBrowser) SideEffect(_ context.Context, _ api.Scope, name string) (api.SideEffectClass, error) {
	if name == "computer_browser_extract" {
		return api.ReadOnly, nil
	}
	return api.ExternalMutation, nil
}
func (b *reportBrowser) Invoke(ctx context.Context, o api.Scope, c providers.ToolCall) (json.RawMessage, error) {
	s, err := harness.ToolSession(ctx, o)
	if err != nil || s.ID != b.session.ID || harness.ToolRunID(ctx) != b.tabRun || b.tabRun == "" || b.outcome != browserflow.DOMDriftFallback || c.Name != "computer_browser_extract" {
		return nil, api.ErrConflict
	}
	b.resumes++
	if op := api.ToolIdempotencyKeyFromContext(ctx); op != "" {
		harness.ReportBrowserAction(ctx, browserflow.BrowserActionTrace{
			TraceID: browserflow.TraceID(b.tabRun, s.ID, s.AgentID, s.AgentVersion, op), RunID: b.tabRun, SessionID: s.ID, OperationID: op,
			Step: 3, Action: "extract", Selector: browserflow.SelectorBundle{ID: "report"}, TargetDomain: "portal.example", Success: true,
			PostCondition: browserflow.PostCondition{Status: 200},
		})
	}
	return json.RawMessage(`{"report":"ready on current tab"}`), nil
}
func (*reportBrowser) RunSkillScript(context.Context, api.Scope, skills.ScriptRequest) (json.RawMessage, error) {
	return nil, fmt.Errorf("unexpected ordinary script path")
}
func (b *reportBrowser) RunBrowserWorkflow(ctx context.Context, owner api.Scope, q skills.ScriptRequest) (hands.Result, error) {
	s, err := harness.ToolSession(ctx, owner)
	key := api.ToolIdempotencyKeyFromContext(ctx)
	if err != nil || s.ID != b.session.ID || owner != b.session.Owner || len(key) != 64 || !q.BrowserWorkflow || q.BundleDigest != b.digest || q.Path != browserflow.ScriptPath ||
		!slices.Equal(q.TargetDomains, []string{"portal.example"}) || q.Sandbox != hands.PersonalLane || string(q.Stdin) != `{"quarter":"2026-Q4"}` || len(q.Args) > 0 || len(q.Env) > 0 {
		return hands.Result{}, api.ErrConflict
	}
	b.tabRun = harness.ToolRunID(ctx)
	b.starts++
	r := &browserflow.Receipt{OperationID: key, Digest: q.BundleDigest, Outcome: b.outcome, CompletedSteps: 4, CurrentURL: "https://portal.example/reports", DurationMS: 900}
	result := hands.Result{Workflow: r, Stdout: "private diagnostic"}
	if b.outcome == browserflow.DOMDriftFallback {
		result.ExitCode = 75
		r.CompletedSteps, r.FailedStep, r.DOMHint = 2, 3, strings.Repeat("control changed ", 14)
	}
	for i, step := range reportManifest().Steps[:r.CompletedSteps] {
		op := browserflow.StepOperationID(key, i+1)
		r.Trace = append(r.Trace, browserflow.BrowserActionTrace{
			TraceID: browserflow.TraceID(b.tabRun, s.ID, s.AgentID, s.AgentVersion, op), RunID: b.tabRun, SessionID: s.ID, OperationID: op,
			Step: i + 1, Action: step.Action, Selector: step.Selector, URL: step.URL, PostCondition: step.PostCondition, TargetDomain: "portal.example", Success: true,
		})
	}
	return result, nil
}
func (b *reportBrowser) StartSkillJob(ctx context.Context, o api.Scope, s, key string, q skills.ScriptRequest) (hands.JobReceipt, error) {
	result, err := b.RunBrowserWorkflow(ctx, o, q)
	if err != nil || s != b.session.ID || key != api.ToolIdempotencyKeyFromContext(ctx) {
		return hands.JobReceipt{}, api.ErrConflict
	}
	job := hands.JobReceipt{ID: "report-job", Skill: q.Skill, Path: q.Path, BundleDigest: q.BundleDigest, SourceHash: hands.BundleScriptFingerprint(q.BundleDigest, q.Path), Lane: hands.PersonalLane, Action: "script", BrowserWorkflow: true, Status: hands.JobRunning}
	b.pending = job
	b.pending.Result = &result
	b.pending.Status = hands.JobSucceeded
	if result.ExitCode == 75 {
		b.pending.Status = hands.JobFailed
	}
	return job, nil
}
func (b *reportBrowser) GetSkillJob(ctx context.Context, o api.Scope, s, id string) (hands.JobReceipt, error) {
	if o != b.session.Owner || s != b.session.ID || id != b.pending.ID || b.tabRun != harness.ToolRunID(ctx) {
		return hands.JobReceipt{}, api.ErrConflict
	}
	b.polls++
	return b.pending, nil
}

type workflowQueue struct {
	manualSwarmRuns
	receipts []browserflow.Receipt
	actions  []browserflow.BrowserActionTrace
	version  int
}

func (q *workflowQueue) CommitRunStep(ctx context.Context, r store.Run, d store.RunStep) (store.Run, error) {
	if d.Status == store.RunWaitingRemoteJob {
		d.WakeAt = time.Unix(1, 0)
	}
	result, err := q.Memory.CommitRunStep(ctx, r, d)
	if err == nil {
		q.actions = append(q.actions, d.BrowserActions...)
	}
	if err == nil && len(d.WorkflowReceipts) > 0 {
		q.receipts = append(q.receipts, d.WorkflowReceipts...)
		q.version = d.BrowserAgentVersion
	}
	return result, err
}

func newReportHarness(t *testing.T, b *reportBrowser, model scriptModel, durable bool) (*DynamicHarness, *workflowQueue) {
	t.Helper()
	ctx := t.Context()
	q := &workflowQueue{manualSwarmRuns: manualSwarmRuns{store.NewMemory()}}
	db := q.Memory
	owner := api.Scope{TenantID: "browser", UserID: "owner"}
	if _, _, err := db.EnsureDot(ctx, owner); err != nil {
		t.Fatal(err)
	}
	files, err := browserflow.SkillFiles(reportManifest())
	if err != nil {
		t.Fatal(err)
	}
	source, err := skills.NewMemory(map[string]map[string]string{"report": files}, b)
	if err != nil {
		t.Fatal(err)
	}
	b.digest, _ = source.BundleDigest("report")
	v := registry.Version{SystemPrompt: "Read report", SandboxPolicy: registry.PersonalComputer, MountedSkills: []registry.MountedSkill{{SkillName: "report", BundleDigest: b.digest}},
		ToolPolicy: registry.ToolPolicy{AlwaysLoadedTools: []string{"run_skill_script", "computer_browser_navigate", "computer_browser_type", "computer_browser_click", "computer_browser_extract"}}}
	cat := db.AgentRegistry()
	if _, err := cat.Create(ctx, owner, registry.Definition{ID: "reporter", Visibility: registry.Private, Archetype: registry.Companion}, v); err != nil {
		t.Fatal(err)
	}
	if _, err := cat.Install(ctx, owner, "reporter", registry.InstallOptions{}); err != nil {
		t.Fatal(err)
	}
	b.session, err = db.OpenAgentSession(ctx, owner, "reporter", "report")
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{Agents: cat, Store: db, Tools: b, Skills: source, MaxInlineToolBytes: 512, RuntimeID: "report-runtime", Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil }}
	if durable {
		cfg.Durable = q
	}
	h, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.Close)
	return h, q
}

func TestBrowserWorkflowDynamicHarness(t *testing.T) {
	for _, durable := range []bool{false, true} {
		for _, outcome := range []string{browserflow.FastSuccess, browserflow.DOMDriftFallback} {
			t.Run(fmt.Sprintf("durable=%t/%s", durable, outcome), func(t *testing.T) {
				defer assertWorkflowMetrics(t, outcome)()
				ctx := t.Context()
				b := &reportBrowser{outcome: outcome}
				turns := 0
				model := scriptModel{next: func(ctx context.Context, q providers.ChatRequest, emit func(providers.ChatDelta) error) error {
					turns++
					last := q.Messages[len(q.Messages)-1]
					if turns == 1 {
						return batch(emit, call("workflow", "run_skill_script", browserScriptArgs))
					}
					if turns == 2 {
						payload := unwrappedIFC(t, ctx, last, "run_skill_script")
						if strings.Contains(payload, "private diagnostic") || strings.Contains(payload, "operation_id") {
							return fmt.Errorf("private details in model view")
						}
						if outcome == browserflow.DOMDriftFallback {
							if len(payload) > 512 || !strings.Contains(payload, "FALLBACK_TO_INTERACTIVE_BROWSER") || !strings.Contains(payload, `"failed_step":3`) || !strings.Contains(payload, "current tab") || !strings.Contains(payload, "https://portal.example/reports") {
								return fmt.Errorf("invalid handoff %s", payload)
							}
							return batch(emit, call("resume", "computer_browser_extract", "{}"))
						}
						if !strings.Contains(payload, "COMPLETED") {
							return fmt.Errorf("failed replay %s", payload)
						}
					} else if !strings.Contains(last.Parts[0].Text, "ready on current tab") {
						return fmt.Errorf("interactive resume failed")
					}
					return finish(emit)
				}}
				h, q := newReportHarness(t, b, model, durable)
				if durable {
					if _, err := h.SubmitRun(ctx, b.session.Owner, b.session.ID, "report", TurnInput{Text: "report 2026-Q4"}); err != nil {
						t.Fatal(err)
					}
					r := claimStepTest(t, q.Memory, "report-runtime")
					for range 16 {
						var err error
						r, err = h.ExecuteRunStep(ctx, r)
						if err != nil {
							t.Fatal(err)
						}
						if r.Status == store.RunWaitingRemoteJob {
							r = claimStepTest(t, q.Memory, "report-rescue")
						}
						if r.Status != store.RunRunning {
							break
						}
					}
					if r.Status != store.RunCompleted || b.polls != 1 || len(q.receipts) != 1 || q.receipts[0].Outcome != outcome || q.version != 1 {
						t.Fatalf("run=%s failure=%s polls=%d receipts=%d version=%d", r.Status, r.LastError, b.polls, len(q.receipts), q.version)
					}
					if len(q.actions) != b.resumes || len(q.receipts[0].Trace) != q.receipts[0].CompletedSteps {
						t.Fatalf("missing or duplicate browser evidence: %d actions, %d replay steps", len(q.actions), len(q.receipts[0].Trace))
					}
				} else if err := h.RunTurn(ctx, b.session.Owner, b.session.ID, TurnInput{Text: "report 2026-Q4"}, func(Event) error { return nil }); err != nil {
					t.Fatal(err)
				}
				if b.starts != 1 || b.tabRun == "" || turns != 2+b.resumes || (b.resumes == 1) != (outcome == browserflow.DOMDriftFallback) {
					t.Fatalf("starts=%d resumes=%d turns=%d", b.starts, b.resumes, turns)
				}
			})
		}
	}
}

func TestBrowserWorkflowRejectsNarrowedGrantsAndUnsafeInputs(t *testing.T) {
	ctx := t.Context()
	b := &reportBrowser{}
	h, _ := newReportHarness(t, b, scriptModel{}, false)
	p, err := h.ResolveExecutionSpec(ctx, b.session, RunOverrides{})
	if err != nil {
		t.Fatal(err)
	}
	c := call("workflow", "run_skill_script", browserScriptArgs)
	if w, err := h.workflow(ctx, p, c); err != nil || w == nil {
		t.Fatalf("mount missing: %v", err)
	}
	h.cfg.ApprovalTools = []string{"computer_browser_click"}
	if h.approvalForCall(ctx, p, c, api.Idempotent) != "tool_policy" {
		t.Fatal("underlying approval bypassed")
	}
	for _, args := range []string{strings.Replace(browserScriptArgs, "2026-Q4", "invalid", 1), strings.Replace(browserScriptArgs, `"stdin"`, `"args":["override"],"stdin"`, 1), strings.Replace(browserScriptArgs, `"stdin"`, `"env":{"X":"x"},"stdin"`, 1)} {
		if _, err = h.workflow(ctx, p, call("bad", "run_skill_script", args)); err == nil {
			t.Fatalf("accepted %q", args)
		}
	}
	restricted := p
	restricted.ToolNames = slices.DeleteFunc(slices.Clone(p.ToolNames), func(name string) bool { return name == "computer_browser_click" })
	if _, err := h.workflow(ctx, restricted, c); err == nil {
		t.Fatal("replay widened click permission")
	}
	for _, trusted := range []bool{true, false} {
		p.AllowedEgressDomains = nil
		if trusted {
			p.AllowedEgressDomains = []string{"portal.example"}
		}
		tracked, err := startIFC(ctx, p, ifc.State{}, 1, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err = ifc.Observe(tracked, "web_fetch"); err != nil {
			t.Fatal(err)
		}
		reason, err := h.checkIFC(tracked, b.session, p, nil, c)
		if err != nil || (reason == api.IFCEgressReason) == trusted {
			t.Fatalf("trusted=%v reason=%s err=%v", trusted, reason, err)
		}
	}
	if b.starts != 0 {
		t.Fatal("validation dispatched a job")
	}
}

func TestBrowserWorkflowIncompleteActionOnlyCheckpoint(t *testing.T) {
	for _, action := range []string{"navigate", "type", "click", "select", "press", "download", "extract"} {
		name := "computer_browser_" + action
		if !isBrowserCall(name) {
			t.Fatalf("unrecorded semantic action %s", action)
		}
		var s runStep
		if err := s.collectAction(call("browser", name, "{}"), "op", nil); err != nil {
			t.Fatal(err)
		}
		var d store.RunStep
		s.browser.attach(&d, 7)
		if !d.BrowserTraceIncomplete || d.BrowserAgentVersion != 7 || len(d.BrowserActions) != 0 {
			t.Fatalf("missing gap-only checkpoint for %s", action)
		}
	}
	for _, n := range []string{"computer_browser_snapshot", "computer_browser_screenshot", "run_skill_script", "extract"} {
		if isBrowserCall(n) {
			t.Fatalf("non-semantic tool %s would invalidate complete traces", n)
		}
	}
}

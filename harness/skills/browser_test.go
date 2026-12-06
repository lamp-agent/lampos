package skills

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/browserflow"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/providers"
)

func testedWorkflow(t *testing.T) (browserflow.Manifest, map[string]string) {
	t.Helper()
	m := browserflow.Manifest{Name: "read-report", SkillKind: browserflow.Kind, TargetDomains: []string{"127.0.0.1:8123"}, FallbackOnDrift: true,
		InputSchema: json.RawMessage(`{"type":"object","properties":{},"required":[],"additionalProperties":false}`)}
	for i := range 4 {
		m.SourceTraceIDs = append(m.SourceTraceIDs, fmt.Sprintf("%064x", i+1))
		m.Steps = append(m.Steps, browserflow.Step{Action: "navigate", URL: fmt.Sprintf("http://127.0.0.1:8123/s%d", i), PostCondition: browserflow.PostCondition{Status: 200}})
	}
	files, err := browserflow.SkillFiles(m)
	if err != nil {
		t.Fatal(err)
	}
	return m, files
}

func TestBrowserWorkflowPrivateManifestAndExactMount(t *testing.T) {
	ctx := t.Context()
	m, files := testedWorkflow(t)
	r, err := NewMemory(map[string]map[string]string{m.Name: files}, nil)
	if err != nil {
		t.Fatal(err)
	}
	digest, ok := r.BundleDigest(m.Name)
	if !ok {
		t.Fatal("workflow not in registry")
	}
	mounts := []api.MountedSkill{{SkillName: m.Name, BundleDigest: digest, AutoExposeReferences: true}}
	for _, policy := range []string{api.AgentSandboxEphemeral, api.AgentSandboxHybridEdge, api.AgentSandboxNone, api.AgentSandboxClientEdge} {
		if _, err := r.Pinned(ctx, mounts, policy); err == nil {
			t.Fatalf("mounted on %s", policy)
		}
	}
	pinned, err := r.Pinned(ctx, mounts, api.AgentSandboxPersonal)
	if err != nil {
		t.Fatal(err)
	}
	allowed := []string{m.Name}
	catalog := pinned.Catalog(allowed)
	if len(catalog) != 1 || catalog[0].SkillKind != browserflow.Kind || !slices.Equal(catalog[0].TargetDomains, m.TargetDomains) || !catalog[0].FallbackOnDrift || len(catalog[0].References) != 0 {
		t.Fatalf("invalid catalog %+v", catalog)
	}
	catalog[0].TargetDomains[0] = "other.example"
	catalog[0].InputSchema[0] = '!'
	again := pinned.Catalog(allowed)[0]
	if !slices.Equal(again.TargetDomains, m.TargetDomains) || !json.Valid(again.InputSchema) {
		t.Fatal("catalog alias mutated pinned grant")
	}
	owner := api.Scope{TenantID: "tenant", UserID: "owner"}
	load := providers.ToolCall{Name: "load_skills", Arguments: `{"skills":[{"skill_name":"read-report"}]}`}
	raw, err := pinned.Invoke(ctx, owner, allowed, load)
	if err != nil || !strings.Contains(string(raw), "127.0.0.1:8123") || strings.Contains(string(raw), m.SourceTraceIDs[0]) {
		t.Fatalf("private manifest in guidance: %s (%v)", raw, err)
	}
	load.Arguments = `{"skills":[{"skill_name":"read-report","reference_paths":["references/workflow.json"]}]}`
	if _, err := pinned.Invoke(ctx, owner, allowed, load); err == nil {
		t.Fatal("model could read private trace identifiers")
	}
	for _, path := range []string{browserflow.ScriptPath, browserflow.ManifestPath, "SKILL.md", "scripts/extra.py"} {
		_, bad := testedWorkflow(t)
		bad[path] += "\n# changed"
		if _, err := NewMemory(map[string]map[string]string{m.Name: bad}, nil); err == nil {
			t.Fatalf("accepted edited bundle %s", path)
		}
	}
}

func TestBrowserWorkflowRequiresAuthenticatedPartialProgress(t *testing.T) {
	m, files := testedWorkflow(t)
	source, err := NewMemory(map[string]map[string]string{m.Name: files}, nil)
	if err != nil {
		t.Fatal(err)
	}
	digest, _ := source.BundleDigest(m.Name)
	q := ScriptRequest{Skill: m.Name, Path: browserflow.ScriptPath, BundleDigest: digest, Sandbox: hands.PersonalLane, BrowserWorkflow: true, workflow: &m, TargetDomains: m.TargetDomains}
	const key = "report-op"
	op := browserflow.StepOperationID(key, 1)
	trace := browserflow.BrowserActionTrace{RunID: "run", SessionID: "session", OperationID: op, Step: 1, TraceID: browserflow.TraceID("run", "session", "reporter", 1, op),
		Action: "navigate", TargetDomain: m.TargetDomains[0], URL: m.Steps[0].URL, PostCondition: m.Steps[0].PostCondition, Success: true}
	receipt := browserflow.Receipt{Digest: digest, OperationID: key, Outcome: browserflow.DOMDriftFallback, CompletedSteps: 1, FailedStep: 2, Trace: []browserflow.BrowserActionTrace{trace}, CurrentURL: m.Steps[0].URL}
	job := hands.JobReceipt{ID: "job", Skill: q.Skill, Path: q.Path, Action: "script", Lane: q.Sandbox, BundleDigest: digest, SourceHash: hands.BundleScriptFingerprint(digest, q.Path),
		Status: hands.JobFailed, BrowserWorkflow: true, Result: &hands.Result{ExitCode: 75, Workflow: &receipt, Stdout: "private stdout"}}
	checked, err := checkedJob(q, job)
	if err != nil {
		t.Fatal(err)
	}
	out, err := JobOutput(checked)
	if err != nil || !strings.Contains(string(out), "FALLBACK_TO_INTERACTIVE_BROWSER") || strings.Contains(string(out), "private stdout") || strings.Contains(string(out), op) {
		t.Fatalf("invalid fallback %s %v", out, err)
	}
	receipt.ActionUnconfirmed = true
	checked, err = checkedJob(q, job)
	if err != nil {
		t.Fatal(err)
	}
	out, err = JobOutput(checked)
	if err != nil || !strings.Contains(string(out), `"action_unconfirmed":true`) || !strings.Contains(string(out), "ask the user for confirmation") || !strings.Contains(string(out), "Do not retry blindly") {
		t.Fatalf("missing reconciliation instructions %s %v", out, err)
	}
	out, err = JobOutputWithLimit(checked, 256)
	if err != nil || len(out) > 256 || !strings.Contains(string(out), `"action_unconfirmed":true`) || !strings.Contains(string(out), "ask the user for confirmation") || !strings.Contains(string(out), "current tab") {
		t.Fatalf("compact result lost safety decision %s %v", out, err)
	}
	receipt.ActionUnconfirmed = false
	for name, bad := range map[string]func(*hands.JobReceipt){
		"exit":            func(j *hands.JobReceipt) { j.Result.ExitCode = 1 },
		"status":          func(j *hands.JobReceipt) { j.Status = hands.JobSucceeded },
		"truncated":       func(j *hands.JobReceipt) { j.Result.Truncated = true },
		"domain":          func(j *hands.JobReceipt) { j.Result.Workflow.CurrentURL = "http://127.0.0.1:8124/other" },
		"trace":           func(j *hands.JobReceipt) { j.Result.Workflow.Trace = nil },
		"wrong-operation": func(j *hands.JobReceipt) { j.Result.Workflow.OperationID = "other" },
		"wrong-digest":    func(j *hands.JobReceipt) { j.Result.Workflow.Digest = strings.Repeat("a", 64) },
		"failed-step":     func(j *hands.JobReceipt) { j.Result.Workflow.FailedStep = 3 },
		"ordinary":        func(j *hands.JobReceipt) { j.BrowserWorkflow = false },
	} {
		tmp, r, w := job, *job.Result, receipt
		tmp.Result = &r
		tmp.Result.Workflow = &w
		bad(&tmp)
		if _, err := checkedJob(q, tmp); err == nil {
			t.Errorf("accepted malformed workflow: %s", name)
		}
	}
	job.Result = &hands.Result{ExitCode: 75, Stdout: `{"status":"FALLBACK_TO_INTERACTIVE_BROWSER"}`}
	checked, err = checkedJob(q, job)
	if err != nil || checked.Result != nil {
		t.Fatalf("untrusted stdout preserved %v", err)
	}
	if _, err = JobOutput(checked); err == nil {
		t.Fatal("stdout fabricated a fallback")
	}
}

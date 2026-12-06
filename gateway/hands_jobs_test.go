package gateway

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/browserflow"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/skills"
	"github.com/lamp-agent/lampos/providers"
)

func defaultHandsSession(ctx context.Context, owner api.Scope, id string) context.Context {
	return harness.WithToolSession(ctx, harness.Session{AgentID: api.DefaultAgentID, AgentVersion: 1, ID: id, Owner: owner})
}

func TestDeclaredJobsUseAuthorizedInputsOnStartAndPoll(t *testing.T) {
	adapter, driver, _ := handsFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	owner := api.Scope{TenantID: "org", UserID: "user"}
	const session = "session"
	ctx = defaultHandsSession(ctx, owner, session)
	reg, err := skills.NewMemoryWithStore(ctx, map[string]map[string]string{"render": {
		"SKILL.md":          "---\nname: render\ndescription: Render a chart\nsandbox: personal_computer\n---\nUse declared renderer.",
		"scripts/render.py": "print(1)",
	}}, adapter, driver.bundles)
	if err != nil {
		t.Fatal(err)
	}
	call := providers.ToolCall{Name: "run_skill_script", Arguments: `{"skill":"render","script":"scripts/render.py","args":["sample"]}`}
	job, err := reg.StartJob(ctx, owner, session, "op-1", []string{"render"}, call)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reg.PollJob(ctx, owner, session, job.ID, nil, call); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("revoked grant: %v", err)
	}
	for job.Status == hands.JobRunning {
		job, err = reg.PollJob(ctx, owner, session, job.ID, []string{"render"}, call)
		if err != nil {
			t.Fatal(err)
		}
		if job.Status == hands.JobRunning {
			time.Sleep(time.Millisecond)
		}
	}
	raw, err := skills.JobOutput(job)
	if err != nil || string(raw) != `{"ran":true}` || job.Lane != hands.PersonalLane {
		t.Fatal(string(raw), job, err)
	}
	specialistCtx := harness.WithToolSession(ctx, harness.Session{ID: session, Owner: owner, AgentID: "operator", AgentVersion: 2})
	derived, err := reg.StartJob(specialistCtx, owner, session, "agent-operation", []string{"render"}, call)
	if err != nil || derived.AgentID != "operator" || derived.AgentVersion != 2 {
		t.Fatal("lost the authorized agent at dispatch", err)
	}
	for derived.Status == hands.JobRunning {
		derived, err = reg.PollJob(specialistCtx, owner, session, derived.ID, []string{"render"}, call)
		if err != nil {
			t.Fatal(err)
		}
	}
	if derived.Status != hands.JobSucceeded {
		t.Fatal(derived.Status)
	}
	for _, stale := range []harness.Session{
		{ID: session, Owner: owner, AgentID: api.DefaultAgentID, AgentVersion: 1},
		{ID: session, Owner: owner, AgentID: "operator", AgentVersion: 1},
	} {
		if _, err := reg.PollJob(harness.WithToolSession(ctx, stale), owner, session, derived.ID, []string{"render"}, call); !errors.Is(err, api.ErrConflict) {
			t.Fatal("accepted a receipt from another agent or version", err)
		}
	}
	for _, tc := range []struct{ name, args string }{
		{"computer_terminal", `{"command":"pwd"}`},
		{"computer_install", `{"args":["requests"]}`},
		{"computer_exec", `{"command":"true"}`},
	} {
		tools := operationalTools{hands: adapter}
		tool := providers.ToolCall{Name: tc.name, Arguments: tc.args}
		r, err := tools.StartToolJob(ctx, owner, session, tc.name, tool)
		if err != nil {
			t.Fatal(err)
		}
		for r.Status == hands.JobRunning {
			r, err = tools.PollToolJob(ctx, owner, session, r.ID, tool)
			if err != nil {
				t.Fatal(err)
			}
			if r.Status == hands.JobRunning {
				time.Sleep(time.Millisecond)
			}
		}
		if r.Status != hands.JobSucceeded || r.Result == nil {
			t.Fatal(r)
		}
		other := providers.ToolCall{Name: "computer_terminal", Arguments: `{"command":"date"}`}
		if _, err := tools.PollToolJob(ctx, owner, session, r.ID, other); !errors.Is(err, api.ErrConflict) {
			t.Fatalf("accepted result for different command: %v", err)
		}
	}
	driver.mu.Lock()
	defer driver.mu.Unlock()
	if len(driver.runs) != 2 || len(driver.operations) != 3 {
		t.Fatalf("unexpected execution counts %d/%d", len(driver.runs), len(driver.operations))
	}
}

func TestBrowserJobReattachesWithoutRepeatingActions(t *testing.T) {
	first, driver, url := handsFixture(t)
	second, err := newHands(HandsConfig{URL: url}, func(string) string { return "test-hands-key" }, nil)
	if err != nil {
		t.Fatal(err)
	}
	begin, resume := operationalTools{hands: first}, operationalTools{hands: second}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	owner := api.Scope{TenantID: "org", UserID: "user"}
	ctx = defaultHandsSession(ctx, owner, "s")
	ctx = harness.WithToolRunID(ctx, "browser-run")
	for _, tc := range []struct{ action, args, changed string }{
		{"navigate", `{"url":"https://example.org/one"}`, `{"url":"https://example.org/two"}`},
		{"click", `{"selector":"#save"}`, `{"selector":"#cancel"}`},
		{"type", `{"selector":"#field","text":"one"}`, `{"selector":"#field","text":"two"}`},
		{"select", `{"selector":"#quarter","value":"Q1"}`, `{"selector":"#quarter","value":"Q2"}`},
		{"press", `{"selector":"#quarter","key":"Enter"}`, `{"selector":"#quarter","key":"Tab"}`},
		{"download", `{"selector":"#report"}`, `{"selector":"#other"}`},
	} {
		call := providers.ToolCall{Name: "computer_browser_" + tc.action, Arguments: tc.args}
		ctx := api.WithToolIdempotencyKey(ctx, tc.action)
		r, err := begin.StartToolJob(ctx, owner, "s", tc.action, call)
		if err != nil {
			t.Fatal(err)
		}
		again, err := resume.StartToolJob(ctx, owner, "s", tc.action, call)
		if err != nil || again.ID != r.ID {
			t.Fatal(again, err)
		}
		for again.Status == hands.JobRunning {
			again, err = resume.PollToolJob(ctx, owner, "s", r.ID, call)
			if err != nil {
				t.Fatal(err)
			}
		}
		out, err := hands.DesktopJobOutput(again)
		if again.Trace == nil || again.Trace.OperationID != tc.action || again.Trace.RunID != "browser-run" || again.Trace.SessionID != "s" {
			t.Fatal("browser job lost its scoped private trace")
		}
		if err != nil || string(out) != `{"browser_action":"`+tc.action+`"}` {
			t.Fatalf("output %s: %v", out, err)
		}
		call.Arguments = tc.changed
		if _, err := resume.StartToolJob(ctx, owner, "s", tc.action, call); !errors.Is(err, api.ErrConflict) {
			t.Fatalf("reattached changed input: %v", err)
		}
		if _, err := resume.PollToolJob(ctx, owner, "s", r.ID, call); !errors.Is(err, api.ErrConflict) {
			t.Fatalf("read receipt for changed input: %v", err)
		}
	}
	driver.mu.Lock()
	defer driver.mu.Unlock()
	if len(driver.operations) != 6 {
		t.Fatalf("browser ran %d actions, want 6", len(driver.operations))
	}
}

func TestBrowserExtractKeepsScopedEvidenceOutOfToolData(t *testing.T) {
	h, driver, _ := handsFixture(t)
	o := operationalTools{hands: h}
	owner := api.Scope{TenantID: "tenant", UserID: "user"}
	ctx := harness.WithToolRunID(defaultHandsSession(t.Context(), owner, "session"), "run")
	ctx = api.WithToolIdempotencyKey(ctx, "extract-one")
	var evidence []browserflow.BrowserActionTrace
	ctx = harness.WithBrowserReporter(ctx, func(a browserflow.BrowserActionTrace) { evidence = append(evidence, a) })
	call := providers.ToolCall{Name: "computer_browser_extract", Arguments: `{"selector":"#heading"}`}
	data, err := o.Invoke(ctx, owner, call)
	if err != nil || string(data) != `{"browser_action":"extract"}` || len(evidence) != 1 || evidence[0].OperationID != "extract-one" || evidence[0].Action != "extract" {
		t.Fatalf("extract data %q, evidence count %d, err %v", data, len(evidence), err)
	}
	if effect, err := o.SideEffect(ctx, owner, call.Name); err != nil || effect != api.ReadOnly {
		t.Fatal("extract should be read-only", err)
	}
	for _, bad := range []providers.ToolCall{
		{Name: call.Name, Arguments: `{"selector":"#heading","run_id":"other"}`},
		{Name: call.Name, Arguments: `{"selector":"#heading","operation_id":"other"}`},
		{Name: "computer_browser_press", Arguments: `{"selector":"#heading","key":"F12"}`},
		{Name: "computer_browser_select", Arguments: `{"selector":"#heading","text":"x"}`},
		{Name: "computer_browser_download", Arguments: `{"selector":"#link","path":"file"}`},
		{Name: "computer_browser_click", Arguments: `{"selector":"#link","method":"Page.getNavigationHistory"}`},
	} {
		if _, err := o.Invoke(ctx, owner, bad); !errors.Is(err, api.ErrInvalid) {
			t.Fatal("accepted invalid arguments", bad.Name, err)
		}
	}
	driver.mu.Lock()
	defer driver.mu.Unlock()
	if len(driver.operations) != 1 || len(evidence) != 1 {
		t.Fatal("rejected requests dispatched")
	}
	q := driver.operations[0]
	for _, key := range []string{"run", "session", "agent", "operation"} {
		other := q
		switch key {
		case "run":
			other.RunID = "another"
		case "session":
			other.SessionID = "another"
		case "agent":
			other.AgentVersion++
		case "operation":
			other.OperationID = "another"
		}
		if !errors.Is(other.ValidateTrace(&evidence[0]), api.ErrConflict) {
			t.Fatal("accepted a trace from a different", key)
		}
	}
}

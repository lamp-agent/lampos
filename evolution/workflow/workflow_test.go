package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/browserflow"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/evolution/crystallizer"
	"github.com/lamp-agent/lampos/providers"
)

type noSlots struct{ providers.Loopback }

func (noSlots) Complete(context.Context, providers.ChatRequest) (providers.ChatResult, error) {
	return providers.ChatResult{Message: providers.Message{Role: api.Assistant, Parts: []providers.Part{{Text: `{"slots":[]}`}}}, FinishReason: "stop"}, nil
}

func TestRebuildEnforcesOriginalBrowserGrantsAndSource(t *testing.T) {
	base := json.RawMessage(`{"agent_id":"reports","version":1,"sandbox_policy":"PERSONAL_COMPUTER","tool_policy":{"allowed_tools":["computer_browser_click","run_skill_script"],"always_loaded_tools":["load_skills"]},"ifc_policy":"STRICT_HITL","mounted_skills":[]}`)
	policy := wire.Policy{Enabled: true, Mode: wire.SuggestOnly, AllowedTargets: []string{wire.SkillCrystallization}}
	e := Evidence{Request: crystallizer.Request{OwnerPrompt: "Open reports", TrustLevel: api.TrustedOwner, Successful: true}}
	for step := 1; step <= 4; step++ {
		op := fmt.Sprintf("button-%d", step)
		e.Request.Steps = append(e.Request.Steps, browserflow.BrowserActionTrace{RunID: "run", SessionID: "sid", Step: step, OperationID: op, TraceID: browserflow.TraceID("run", "sid", "reports", 1, op), Success: true, Action: "click", Selector: browserflow.SelectorBundle{TestID: op}, TargetDomain: "reports.example", PostCondition: browserflow.PostCondition{Status: 200}})
	}
	compiler := crystallizer.BrowserTraceCrystallizer{Resolve: func(context.Context, providers.Role) (providers.ChatProvider, error) { return noSlots{}, nil }}
	out, err := compiler.Compile(t.Context(), e.Request)
	if err != nil {
		t.Fatal(err)
	}
	x := &wire.BrowserProposal{SignalID: "signal", CaseID: "case", Manifest: out.Workflow}
	p, err := construct(base, policy, e, x, out.Digest)
	if err != nil || Validate(base, policy, e, p) != nil {
		t.Fatal("verified proposal rejected", err)
	}
	for _, restriction := range []string{"PERSONAL_COMPUTER", "computer_browser_click", "run_skill_script", "load_skills"} {
		weakened := json.RawMessage(strings.Replace(string(base), restriction, api.AgentSandboxHybridEdge, 1))
		if _, err := construct(weakened, policy, e, x, out.Digest); !errors.Is(err, api.ErrForbidden) {
			t.Fatalf("missing %s accepted", restriction)
		}
	}
	altered := p
	altered.Blueprint = json.RawMessage(strings.Replace(string(p.Blueprint), "STRICT_HITL", "AUDIT_ONLY", 1))
	if Validate(base, policy, e, altered) == nil {
		t.Fatal("altered candidate privilege accepted")
	}
	altered = p
	altered.MutationDiff = json.RawMessage(`{"browser_workflow":{"source_trace_ids":["leak"]}}`)
	if Validate(base, policy, e, altered) == nil {
		t.Fatal("private metadata in diff accepted")
	}
	e.Request.Steps[2].Selector.TestID = "not-demonstrated"
	if Validate(base, policy, e, p) == nil {
		t.Fatal("stale selector accepted")
	}
}

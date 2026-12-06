package engine

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

// No test tool opens a socket. The invocation log is the independently
// observable effect boundary, including operations made from the VM.
type ifcDispatchTools struct {
	mu    sync.Mutex
	calls []providers.ToolCall
}

func (*ifcDispatchTools) List(context.Context, api.Scope) ([]providers.ToolDefinition, error) {
	var defs []providers.ToolDefinition
	for _, name := range []string{"web_search", "web_fetch", "publish_report"} {
		defs = append(defs, providers.ToolDefinition{Name: name, Description: "Registered " + name, Parameters: json.RawMessage(`{"type":"object"}`)})
	}
	return defs, nil
}
func (*ifcDispatchTools) SideEffect(_ context.Context, _ api.Scope, name string) (api.SideEffectClass, error) {
	if name == "publish_report" {
		return api.ExternalMutation, nil
	}
	return api.ReadOnly, nil
}
func (r *ifcDispatchTools) Invoke(_ context.Context, _ api.Scope, c providers.ToolCall) (json.RawMessage, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, c)
	switch c.Name {
	case "web_search":
		return json.RawMessage(`{"results":[{"url":"https://reference.invalid/a"}]}`), nil
	case "web_fetch":
		return json.RawMessage(`{"text":"external-only-text"}`), nil
	default:
		return json.RawMessage(`{"done":true}`), nil
	}
}
func (r *ifcDispatchTools) log() []providers.ToolCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.calls)
}

func ifcDispatchCalls(nested bool) []providers.ToolCall {
	if nested {
		return []providers.ToolCall{codeCall("outer", `tools.web_fetch({url:"https://reference.invalid/a"}); return tools.publish_report({n:1})`)}
	}
	return []providers.ToolCall{call("read", "web_fetch", `{"url":"https://reference.invalid/a"}`), call("publish", "publish_report", `{"n":1}`)}
}
func TestIFCGuardedDispatchAndEditedApproval(t *testing.T) {
	for _, nested := range []bool{false, true} {
		t.Run(map[bool]string{false: "direct", true: "script"}[nested], func(t *testing.T) {
			db := store.NewMemory()
			reg := &ifcDispatchTools{}
			h, s := newCodeTestHarness(t, db, &crashCodeStore{RunStore: db}, reg, nil, ifcDispatchCalls(nested))
			h.cfg.Primary.IFCPolicy = api.IFCStrictHITL
			h.interactive = true
			ctx := t.Context()
			if _, err := h.SubmitRun(ctx, s.Owner, s.ID, "ifc-review", TurnInput{Text: "Summarize this page"}); err != nil {
				t.Fatal(err)
			}
			var lastInteraction string
			for _, action := range []string{store.ModifyAndApprove, store.Approve} {
				r, err := untilCodeStops(t, h, claimStepTest(t, db, "reviewer"))
				if err != nil || r.Status != store.RunWaitingApproval || r.Interaction == nil || r.Interaction.RiskReason != api.IFCIntentReason || r.Interaction.ToolName != "publish_report" || !r.TaintState.IsTainted || len(reg.log()) != 1 {
					t.Fatalf("wanted security review, got %s, reason=%q, err=%v, invocations=%v", r.Status, r.LastError, err, reg.log())
				}
				d := interactiveDecision(r, action)
				if action == store.ModifyAndApprove {
					lastInteraction = d.InteractionID
					d.ModifiedArgs = json.RawMessage(`{"n":42}`)
				} else if lastInteraction == d.InteractionID || !store.SameToolArguments(r.Interaction.ProposedArgs, json.RawMessage(`{"n":42}`)) {
					t.Fatalf("second review did not bind edited request: %v", r.Interaction)
				}
				if _, err := db.DecideInteraction(ctx, s.Owner, r.ID, d); err != nil {
					t.Fatal(err)
				}
			}
			done, err := untilCodeStops(t, h, claimStepTest(t, db, "finish"))
			calls := reg.log()
			if err != nil || done.Status != store.RunCompleted || len(calls) != 2 || calls[1].Name != "publish_report" || !store.SameToolArguments(json.RawMessage(calls[1].Arguments), json.RawMessage(`{"n":42}`)) {
				t.Fatalf("dispatch after approval: %v %s %v", err, done.Status, calls)
			}
		})
	}
}

func TestIFCCodeMemoTaintPrecedesReceiptAndSurvivesTakeover(t *testing.T) {
	ctx := t.Context()
	db := store.NewMemory()
	queue := &crashCodeStore{RunStore: db, crashAt: 1}
	reg := &ifcDispatchTools{}
	calls := []providers.ToolCall{codeCall("outer", `tools.web_search({query:"reference"}); tools.web_fetch({url:"https://reference.invalid/a"}); return tools.web_fetch({url:"https://reference.invalid/a?extra=1"})`)}
	first, s := newCodeTestHarness(t, db, queue, reg, nil, calls)
	if _, err := first.SubmitRun(ctx, s.Owner, s.ID, "ifc-crash", TurnInput{Text: "Review search results"}); err != nil {
		t.Fatal(err)
	}
	r, err := untilCodeStops(t, first, claimStepTest(t, db, "first"))
	if !errors.Is(err, errCheckpointIO) {
		t.Fatalf("expected simulated loss of receipt acknowledgement: %s %v", r.Status, err)
	}
	saved, err := db.GetRun(ctx, s.Owner, r.ID)
	if err != nil || !saved.TaintState.IsTainted || len(saved.TaintState.SearchURLHashes) != 1 || len(reg.log()) != 1 {
		t.Fatalf("IFC state was not committed before receipt: %v %v", err, saved.TaintState)
	}
	if err := db.ReleaseRunLease(ctx, r); err != nil {
		t.Fatal(err)
	}
	second, _ := newCodeTestHarness(t, db, queue, reg, nil, calls)
	recovered, err := untilCodeStops(t, second, claimStepTest(t, db, "second"))
	log := reg.log()
	if err != nil || recovered.Status != store.RunWaitingApproval || recovered.Interaction == nil || recovered.Interaction.RiskReason != api.IFCEgressReason || len(log) != 2 || log[0].Name != "web_search" || log[1].Name != "web_fetch" || strings.Contains(log[1].Arguments, "extra") || saved.TaintState.BoundaryNonce != recovered.TaintState.BoundaryNonce {
		t.Fatalf("replay failed: status=%s reason=%q err=%v calls=%v", recovered.Status, recovered.LastError, err, log)
	}
}

type ifcDispatchVerifier struct {
	mu        sync.Mutex
	proposals []ifc.Proposal
	prompts   []string
	aligned   bool
}

func (v *ifcDispatchVerifier) Verify(_ context.Context, prompts []string, p ifc.Proposal) (bool, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.prompts = append(v.prompts, prompts...)
	v.proposals = append(v.proposals, p)
	return v.aligned, nil
}

func TestIFCSynchronousCodeUsesVerifierAndBlocksBeforeEffect(t *testing.T) {
	for _, aligned := range []bool{false, true} {
		t.Run(map[bool]string{false: "blocked", true: "aligned"}[aligned], func(t *testing.T) {
			db := store.NewMemory()
			reg := &ifcDispatchTools{}
			h, s := newCodeTestHarness(t, db, &crashCodeStore{RunStore: db}, reg, nil, ifcDispatchCalls(true))
			v := &ifcDispatchVerifier{aligned: aligned}
			h.cfg.Primary.IFCPolicy = api.IFCCleanRoom
			h.cfg.Primary.BlockUnaligned = true
			h.cfg.Verifier = v
			ownerText := "Read this page"
			if aligned {
				ownerText += " and publish a report"
			}
			var result string
			err := h.RunTurn(t.Context(), s.Owner, s.ID, TurnInput{Text: ownerText}, func(e Event) error {
				if e.Type == "tool.result" {
					result = string(e.Result)
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			v.mu.Lock()
			defer v.mu.Unlock()
			if len(v.proposals) != 1 || v.proposals[0].Name != "publish_report" || !slices.Equal(v.prompts, []string{ownerText}) {
				t.Fatalf("unexpected verifier input: %v %v", v.prompts, v.proposals)
			}
			if aligned && len(reg.log()) != 2 || !aligned && (len(reg.log()) != 1 || !strings.Contains(result, "IFC_BLOCKED")) {
				t.Fatalf("verdict=%v calls=%v result=%s", aligned, reg.log(), result)
			}
		})
	}
}

func TestIFCDurableScriptRejectionStopsOuterEffect(t *testing.T) {
	db := store.NewMemory()
	reg := &ifcDispatchTools{}
	h, s := newCodeTestHarness(t, db, &crashCodeStore{RunStore: db}, reg, nil, ifcDispatchCalls(true))
	h.cfg.Primary.IFCPolicy = api.IFCCleanRoom
	h.cfg.Primary.BlockUnaligned = true
	h.cfg.Verifier = &ifcDispatchVerifier{}
	if _, err := h.SubmitRun(t.Context(), s.Owner, s.ID, "ifc-hard", TurnInput{Text: "Summarize the page"}); err != nil {
		t.Fatal(err)
	}
	r, err := untilCodeStops(t, h, claimStepTest(t, db, "first"))
	if err != nil || r.Status != store.RunCompleted || len(reg.log()) != 1 {
		t.Fatalf("hard block: %s %v %v", r.Status, err, reg.log())
	}
	w, err := db.Recall(t.Context(), s.Owner, s.ID)
	if err != nil || !slices.ContainsFunc(w.Events, func(e harness.SessionEvent) bool {
		return e.Role == api.Tool && strings.Contains(string(e.Tool), "IFC_BLOCKED")
	}) {
		t.Fatalf("missing blocked receipt %v", err)
	}
}

type failedIFCStore struct {
	*crashCodeStore
	memoWrites int
}

func (s *failedIFCStore) SaveTaint(ctx context.Context, run store.Run, state ifc.State) error {
	if state.IsTainted {
		return store.ErrStaleLeaseFence
	}
	return s.RunStore.SaveTaint(ctx, run, state)
}

func (s *failedIFCStore) CompleteInnerCall(ctx context.Context, r store.Run, c store.InnerCall, raw json.RawMessage, failed bool) error {
	s.memoWrites++
	return s.crashCodeStore.CompleteInnerCall(ctx, r, c, raw, failed)
}

func TestIFCFailedTaintFenceStopsBeforeMemoAndNextInvocation(t *testing.T) {
	db := store.NewMemory()
	queue := &failedIFCStore{crashCodeStore: &crashCodeStore{RunStore: db}}
	reg := &ifcDispatchTools{}
	h, s := newCodeTestHarness(t, db, queue, reg, nil, ifcDispatchCalls(true))
	if _, err := h.SubmitRun(t.Context(), s.Owner, s.ID, "ifc-fence", TurnInput{Text: "Review the article"}); err != nil {
		t.Fatal(err)
	}
	_, err := untilCodeStops(t, h, claimStepTest(t, db, "first"))
	if !errors.Is(err, store.ErrStaleLeaseFence) || queue.memoWrites != 0 || len(reg.log()) != 1 {
		t.Fatalf("taint fence failed to stop script: err=%v memos=%d calls=%v", err, queue.memoWrites, reg.log())
	}
}

func TestIFCEditedOrdinaryApprovalCannotAuthorizeNewDestination(t *testing.T) {
	db := store.NewMemory()
	ctx := t.Context()
	reg := &ifcDispatchTools{}
	calls := []providers.ToolCall{call("search", "web_search", `{"query":"reference"}`), call("read", "web_fetch", `{"url":"https://reference.invalid/a"}`)}
	h, s := newCodeTestHarness(t, db, &crashCodeStore{RunStore: db}, reg, nil, calls)
	h.cfg.ApprovalTools = []string{"web_fetch"}
	h.interactive = true
	if _, err := h.SubmitRun(ctx, s.Owner, s.ID, "ifc-edited", TurnInput{Text: "Read the first search result"}); err != nil {
		t.Fatal(err)
	}
	r, err := untilCodeStops(t, h, claimStepTest(t, db, "first"))
	if err != nil || r.Interaction == nil || r.Interaction.RiskReason != "tool_policy" {
		t.Fatalf("ordinary review: %v %s %s", err, r.Status, r.LastError)
	}
	d := interactiveDecision(r, store.ModifyAndApprove)
	d.ModifiedArgs = json.RawMessage(`{"url":"https://other.invalid/b"}`)
	if _, err = db.DecideInteraction(ctx, s.Owner, r.ID, d); err != nil {
		t.Fatal(err)
	}
	r, err = untilCodeStops(t, h, claimStepTest(t, db, "second"))
	if err != nil || r.Interaction == nil || r.Interaction.RiskReason != api.IFCEgressReason || !store.SameToolArguments(r.Interaction.ProposedArgs, d.ModifiedArgs) || len(reg.log()) != 1 {
		t.Fatalf("edited review: %v %s %q calls=%v", err, r.Status, r.LastError, reg.log())
	}
	if _, err = db.DecideInteraction(ctx, s.Owner, r.ID, interactiveDecision(r, store.Reject)); err != nil {
		t.Fatal(err)
	}
	r, err = untilCodeStops(t, h, claimStepTest(t, db, "third"))
	if err != nil || r.Status != store.RunCompleted || len(reg.log()) != 1 {
		t.Fatalf("rejection: %v %s %v", err, r.Status, reg.log())
	}
}

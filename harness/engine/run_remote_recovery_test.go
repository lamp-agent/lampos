package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

// The host can reject a later request before looking up its operation ledger.
// That refusal says nothing about a command accepted on the first connection.
type refusedReattachJobs struct {
	jobToolFixture
	mismatch  bool
	status    int
	loseStart bool
	accepted  map[string]providers.ToolCall
	keys      []string
}

func (j *refusedReattachJobs) StartToolJob(ctx context.Context, _ api.Scope, _ string, key string, c providers.ToolCall) (hands.JobReceipt, error) {
	j.keys = append(j.keys, key)
	if key == "" || api.ToolIdempotencyKeyFromContext(ctx) != key || (len(j.keys) > 1 && j.accepted[key] != c) {
		j.mismatch = true
	}
	if j.loseStart && len(j.keys) == 1 {
		j.accepted[key] = c
		return hands.JobReceipt{}, api.TransportError{Cause: io.EOF}
	}
	return hands.JobReceipt{}, hands.StatusError{Code: j.status}
}

func TestRemoteStartRefusalAcrossReplicas(t *testing.T) {
	for _, nested := range []bool{false, true} {
		route := map[bool]string{false: "direct", true: "code"}[nested]
		for _, status := range []int{http.StatusBadRequest, http.StatusForbidden} {
			for _, tc := range []struct {
				name          string
				lost, tainted bool
			}{
				{"first-refused", false, false},
				{"lost-then-refused", true, false},
				{"approved-lost-then-refused", true, true},
			} {
				t.Run(fmt.Sprintf("%s/%d/%s", route, status, tc.name), func(t *testing.T) {
					testRemoteStartRefusal(t, nested, status, tc.lost, tc.tainted)
				})
			}
		}
	}
}

func testRemoteStartRefusal(t *testing.T, nested bool, status int, lost, tainted bool) {
	ctx := t.Context()
	db := store.NewMemory()
	queue := &codeJobTestQueue{crashCodeStore: crashCodeStore{RunStore: db}}
	jobs := &refusedReattachJobs{status: status, loseStart: lost, accepted: make(map[string]providers.ToolCall)}
	const args = `{"command":"echo","args":["approved"]}`
	c := call("command", "computer_exec", args)
	if nested {
		c = codeCall("script", "return tools.computer_exec("+args+")")
	}
	a, session := newCodeTestHarness(t, db, queue, jobs, jobs, []providers.ToolCall{c})
	b, _ := newCodeTestHarness(t, db, queue, jobs, jobs, []providers.ToolCall{c})
	submit := ctx
	if tainted {
		submit = harness.WithUntrustedInterop(ctx)
	}
	run, err := a.SubmitRun(submit, session.Owner, session.ID, "start", TurnInput{Text: "run command"})
	if err != nil {
		t.Fatal(err)
	}
	callID, op := c.ID, api.ToolIdempotencyKey(run.ID, 1, c.ID)
	if nested {
		op = codeKey(run.ID, 1, c.ID, 1)
		callID = op
	}
	resume := func(h *DynamicHarness, worker string) store.Run {
		t.Helper()
		r, err := untilCodeStops(t, h, claimStepTest(t, db, worker))
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	checkFence := func(wantUsable bool) {
		t.Helper()
		_, usable, err := db.MutationGeneration(ctx, session.Owner, session.ID)
		if err != nil || usable != wantUsable {
			t.Errorf("speculative reads usable=%t, want %t: %v", usable, wantUsable, err)
		}
	}
	checkCommand := func(r store.Run) {
		t.Helper()
		p := r.Interaction
		if r.Status != store.RunWaitingApproval || p == nil || p.CallID != callID ||
			p.ToolName != "computer_exec" || !store.SameToolArguments(p.ProposedArgs, json.RawMessage(args)) {
			t.Fatalf("expected the exact command for review, status=%s interaction=%+v", r.Status, p)
		}
	}
	submitStart := func(h *DynamicHarness, worker string) store.Run {
		t.Helper()
		before := len(jobs.keys)
		r := resume(h, worker)
		if tainted {
			checkCommand(r)
			if !r.TaintState.IsTainted || !api.IsIFCReason(r.Interaction.RiskReason) || len(jobs.keys) != before {
				t.Fatalf("command dispatched without fresh IFC approval: starts=%d", len(jobs.keys))
			}
			d := interactiveDecision(r, store.Approve)
			if _, err := db.DecideInteraction(submit, session.Owner, r.ID, d); !errors.Is(err, api.ErrForbidden) {
				t.Fatalf("untrusted approval: %v", err)
			}
			if _, err := db.DecideInteraction(ctx, session.Owner, r.ID, d); err != nil {
				t.Fatal(err)
			}
			r = resume(h, worker+"-approved")
		}
		return r
	}

	r := submitStart(a, "first")
	if !lost {
		checkFence(true)
		if jobs.mismatch || r.Status != store.RunCompleted || r.Interaction != nil || len(jobs.accepted) != 0 ||
			!slices.Equal(jobs.keys, []string{op}) || jobs.polls != 0 {
			t.Fatalf("initial refusal status=%s starts=%v polls=%d", r.Status, jobs.keys, jobs.polls)
		}
		return
	}
	var cp runCheckpoint
	if r.Status != store.RunWaitingTimer || json.Unmarshal(r.Checkpoint, &cp) != nil || cp.JobID != "" ||
		cp.RemoteFailures != 1 || jobs.accepted[op].ID != callID || len(jobs.accepted) != 1 {
		t.Fatalf("lost start status=%s failures=%d accepted=%d", r.Status, cp.RemoteFailures, len(jobs.accepted))
	}
	checkFence(false)
	r = submitStart(b, "replacement")
	checkFence(false)
	if jobs.mismatch || !slices.Equal(jobs.keys, []string{op, op}) || jobs.polls != 0 {
		t.Fatalf("retry changed operation: starts=%v polls=%d", jobs.keys, jobs.polls)
	}
	events, err := db.ListRunEvents(ctx, session.Owner, session.ID, 0, 100)
	if err != nil || slices.ContainsFunc(events, func(e store.RunEvent) bool { return e.Type == "tool.result" }) {
		t.Errorf("unresolved operation produced a tool receipt: %v", err)
	}
	checkCommand(r)
	if r.Interaction.RiskReason != reconciliationRequired || !slices.Equal(r.Interaction.AllowedDecisions, []string{store.Reject}) {
		t.Fatalf("unexpected recovery choices: %+v", r.Interaction)
	}
	if _, err := db.DecideInteraction(ctx, session.Owner, r.ID, interactiveDecision(r, store.Approve)); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("recovery allowed a new dispatch: %v", err)
	}
	if next, err := db.ClaimRun(ctx, "unexpected", time.Minute); err != nil || next != nil {
		t.Fatalf("unresolved operation eligible for replay: %v", err)
	}
	if _, err := db.DecideInteraction(ctx, session.Owner, r.ID, interactiveDecision(r, store.Reject)); err != nil {
		t.Fatal(err)
	}
	if r = resume(a, "reconciled"); r.Status != store.RunCompleted || len(jobs.keys) != 2 || jobs.polls != 0 {
		t.Fatalf("rejection reissued command: status=%s starts=%v polls=%d", r.Status, jobs.keys, jobs.polls)
	}
}

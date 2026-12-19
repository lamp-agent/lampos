package store

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

type approvalRepository interface {
	runRepository
	InteractionStore
	ListWaitingApprovals(context.Context, api.Scope, string, int) ([]Run, error)
	WorkbenchHistoryStore
	InnerCallStore
}

func TestMemoryRunRetryApproval(t *testing.T) {
	repo := NewMemory()
	exerciseRunRetryApproval(t, repo, repo)
}

func TestPostgresRunRetryApproval(t *testing.T) {
	a, b := isolatedDispatchPools(t)
	exerciseRunRetryApproval(t, a, b)
}

func exerciseRunRetryApproval(t *testing.T, a, b approvalRepository) {
	ctx := t.Context()
	owner := api.Scope{TenantID: "review", UserID: newID()}
	foreign := api.Scope{TenantID: "other", UserID: owner.UserID}
	dot, _, err := a.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	task, err := harness.Manual(dot, newID(), harness.Task)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.CreateTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	newRun := func() Run {
		t.Helper()
		r, err := a.CreateRun(ctx, Run{Owner: owner, SessionID: task.ID, Input: json.RawMessage(`{}`)})
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	run := newRun()
	claim := func() Run {
		t.Helper()
		r, err := b.ClaimRun(ctx, "worker", time.Minute)
		if err != nil || r == nil || r.ID != run.ID {
			t.Fatal("claim", r, err)
		}
		return *r
	}
	fence := claim()
	const outer = "script-1"
	const scriptArgs = `{"script":"return tools.send_email()"}`
	inner := InnerCall{ModelStep: 2, OuterCallID: outer, Index: 1, Name: "send_email", Arguments: json.RawMessage(`{"subject":"private-content","a":1e3}`),
		SideEffectClass: string(api.ExternalMutation), IdempotencyKey: InnerToolIdempotencyKey(run.ID, 2, outer, 1)}
	if _, fresh, err := a.BeginInnerCall(ctx, fence, inner); err != nil || !fresh {
		t.Fatal("write intent", fresh, err)
	}
	park := func(fence Run) Run {
		t.Helper()
		raw, _ := json.Marshal(map[string]any{"phase": "TOOL_DISPATCHING", "ModelStep": 2, "NextCall": 0, "IntentEpoch": fence.LeaseEpoch,
			"tool_intent":               ToolDispatchIntent{Route: "journaled_code", Class: api.ExternalMutation, Key: api.ToolIdempotencyKey(run.ID, 2, outer), RequestHash: ToolCallFingerprint("run_tool_script", scriptArgs)},
			"uncertain_inner_args_hash": InnerArgumentsHash(inner.Arguments),
			"Calls":                     []map[string]string{{"ID": outer, "Name": "run_tool_script", "Arguments": scriptArgs}},
			"interaction":               recoveryPrompt(inner.IdempotencyKey, inner.Name, inner.Arguments), "inner_effect_class": api.ExternalMutation, "uncertain_inner_index": 1,
			"uncertain_inner_hash": InnerCallFingerprint(inner), "preserve_new_field": "private-checkpoint-only"})
		r, err := a.CommitRunStep(ctx, fence, RunStep{Status: RunWaitingApproval, LastError: UncertainSideEffect, Checkpoint: raw})
		if err != nil || r.Interaction == nil || r.Interaction.ToolName != inner.Name {
			t.Fatal("missing public approval", r.Interaction, err)
		}
		return r
	}
	parked := park(fence)
	confirm := recoveryDecision(parked.Interaction)
	for _, other := range []api.Scope{foreign, {TenantID: owner.TenantID, UserID: newID()}} {
		if _, err := b.DecideInteraction(ctx, other, run.ID, confirm); !errors.Is(err, ErrNotFound) {
			t.Fatal("foreign approval", err)
		}
	}
	wrong := confirm
	wrong.InteractionID = newID()
	if _, err := b.DecideInteraction(ctx, owner, run.ID, wrong); !errors.Is(err, api.ErrConflict) {
		t.Fatal("mismatched interaction", err)
	}
	later := newRun()
	windows, err := b.WorkbenchTasks(ctx, owner, "", 10)
	if err != nil || len(windows) != 1 || windows[0].LatestRun == nil || windows[0].LatestRun.ID != later.ID ||
		windows[0].PendingApprovalRun == nil || windows[0].PendingApprovalRun.Interaction == nil || windows[0].PendingApprovalRun.Interaction.InteractionID != confirm.InteractionID {
		t.Fatal("queued run hid approval", windows, err)
	}
	waiting, err := a.ListWaitingApprovals(ctx, owner, task.ID, 1)
	if err != nil || len(waiting) != 1 || waiting[0].ID != run.ID {
		t.Fatal("waiting filter", waiting, err)
	}
	var wg sync.WaitGroup
	for _, replica := range []approvalRepository{a, b, a, b} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, err := replica.DecideInteraction(ctx, owner, run.ID, confirm)
			if err != nil || r.Status != RunQueued || r.CheckpointStep != parked.CheckpointStep+1 || r.Interaction != nil {
				t.Errorf("concurrent approval: %s, step %d, %v", r.Status, r.CheckpointStep, err)
			}
		}()
	}
	wg.Wait()
	competing := confirm
	competing.Decision = Reject
	if _, err := b.DecideInteraction(ctx, owner, run.ID, competing); !errors.Is(err, api.ErrConflict) {
		t.Fatal("conflicting action replaced a committed decision", err)
	}
	fence = claim()
	var fields map[string]json.RawMessage
	var marker InteractionDecision
	if json.Unmarshal(fence.Checkpoint, &fields) != nil || json.Unmarshal(fields["interaction_decision"], &marker) != nil || marker.Decision != Approve || marker.CallID != inner.IdempotencyKey || marker.InteractionID != confirm.InteractionID || fields["preserve_new_field"] == nil {
		t.Fatal("lost checkpoint or wrong approval")
	}
	changed := inner
	changed.Arguments = json.RawMessage(`{"subject":"different"}`)
	if _, _, err := b.BeginInnerCall(ctx, fence, changed); !errors.Is(err, api.ErrConflict) {
		t.Fatal("changed invocation received permission", err)
	}
	if _, fresh, err := b.BeginInnerCall(ctx, fence, inner); err != nil || !fresh {
		t.Fatal("approved attempt", fresh, err)
	}
	if _, fresh, err := b.BeginInnerCall(ctx, fence, inner); err != nil || fresh {
		t.Fatal("approved twice", fresh, err)
	}
	next := park(fence)
	if next.Interaction.InteractionID == confirm.InteractionID {
		t.Fatal("reused interaction ID across a second uncertain outcome")
	}
	if replay, err := a.DecideInteraction(ctx, owner, run.ID, confirm); err != nil || replay.Status != RunWaitingApproval || replay.CheckpointStep != next.CheckpointStep || replay.Interaction == nil || replay.Interaction.InteractionID != next.Interaction.InteractionID {
		t.Fatal("replay advanced a new uncertainty", replay, err)
	}
	if _, err := a.CancelRun(ctx, owner, run.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := b.DecideInteraction(ctx, owner, run.ID, recoveryDecision(next.Interaction)); !errors.Is(err, api.ErrConflict) {
		t.Fatal("resurrected canceled run", err)
	}
	events, err := a.ListRunEvents(ctx, owner, task.ID, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for _, e := range events {
		if e.Type == contracts.DecisionEvent {
			var receipt contracts.DecisionReceipt
			var shown struct {
				Subject string
				A       float64
			}
			if err := json.Unmarshal(e.Data, &receipt); err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(receipt.ProposedArgs, &shown); err != nil {
				t.Fatal(err)
			}
			if receipt.Actor != owner || receipt.RequestHash != contracts.DecisionHash(confirm) || receipt.CallID != inner.IdempotencyKey || receipt.InteractionID != confirm.InteractionID || receipt.ToolName != inner.Name || shown.Subject != "private-content" || shown.A != 1000 {
				t.Fatal("missing human decision provenance", receipt)
			}
			count++
		}
		if strings.Contains(string(e.Data), "private-checkpoint-only") {
			t.Fatal("private checkpoint leaked to journal")
		}
	}
	if count != 1 {
		t.Fatal("journal approval receipts", count)
	}
}

func recoveryPrompt(callID, name string, args json.RawMessage) *Interaction {
	return &Interaction{Kind: InteractionHITL, RiskReason: UncertainSideEffect, InteractionID: newID(), CallID: callID, ToolName: name, ProposedArgs: args, AllowedDecisions: []string{Approve, ModifyAndApprove, Reject}}
}

func recoveryDecision(prompt *Interaction) InteractionDecision {
	return InteractionDecision{InteractionID: prompt.InteractionID, CallID: prompt.CallID, Decision: Approve}
}

func TestRetryApprovalRequiresMatchingDispatch(t *testing.T) {
	run := Run{ID: newID(), Status: RunWaitingApproval, CheckpointStep: 5, LeaseEpoch: 2, LastError: UncertainSideEffect}
	const name = "send_email"
	key := api.ToolIdempotencyKey(run.ID, 1, "call")
	checkpoint := func() contracts.InteractionCheckpoint {
		c := contracts.InteractionCheckpoint{Phase: "TOOL_DISPATCHING", IntentEpoch: 1, ModelStep: 1, NextCall: 0,
			Interaction: recoveryPrompt("call", name, json.RawMessage("{}")),
			Dispatch:    &ToolDispatchIntent{Class: api.ExternalMutation, Key: key, RequestHash: ToolCallFingerprint(name, "{}"), Route: "direct"}}
		c.Calls = append(c.Calls, struct{ ID, Name, Arguments string }{"call", name, "{}"})
		return c
	}
	check := func(t *testing.T, r Run, c contracts.InteractionCheckpoint, allowed bool) {
		t.Helper()
		r.Checkpoint, _ = json.Marshal(c)
		decision := InteractionDecision{InteractionID: newID(), CallID: "call", Decision: Approve}
		if c.Interaction != nil {
			decision = recoveryDecision(c.Interaction)
		}
		if _, _, err := contracts.DecisionCheckpoint(r, decision); (err == nil) != allowed {
			t.Fatalf("decision error = %v, want allowed=%v", err, allowed)
		}
	}
	check(t, run, checkpoint(), true)
	t.Run("prior edit became uncertain", func(t *testing.T) {
		c := checkpoint()
		c.EffectiveArgs = `{"amount":90,"currency":"CNY"}`
		c.Interaction.ProposedArgs = json.RawMessage(`{"currency":"CNY","amount":9e1}`)
		check(t, run, c, true)
		c.Interaction.ProposedArgs = json.RawMessage("{}")
		check(t, run, c, false)
	})
	for _, tc := range []struct {
		name string
		edit func(*contracts.InteractionCheckpoint)
	}{
		{"missing dispatch", func(c *contracts.InteractionCheckpoint) { c.Dispatch = nil }},
		{"missing approval intent", func(c *contracts.InteractionCheckpoint) { c.Interaction = nil }},
		{"saved model has not dispatched", func(c *contracts.InteractionCheckpoint) { c.Phase = "MODEL_TURN_SAVED" }},
		{"no write epoch", func(c *contracts.InteractionCheckpoint) { c.IntentEpoch = 0 }},
		{"wrong epoch", func(c *contracts.InteractionCheckpoint) { c.IntentEpoch = 3 }},
		{"already approved", func(c *contracts.InteractionCheckpoint) { c.Decision = &InteractionDecision{} }},
		{"attached job", func(c *contracts.InteractionCheckpoint) { c.JobID = "job" }},
		{"changed tool name", func(c *contracts.InteractionCheckpoint) { c.Interaction.ToolName = "send_other" }},
		{"changed arguments", func(c *contracts.InteractionCheckpoint) { c.Calls[0].Arguments = "null" }},
		{"changed shown arguments", func(c *contracts.InteractionCheckpoint) {
			c.Interaction.ProposedArgs = json.RawMessage(`{"unexpected":true}`)
		}},
		{"changed intent key", func(c *contracts.InteractionCheckpoint) { c.Interaction.CallID = strings.Repeat("a", 64) }},
		{"changed durable key", func(c *contracts.InteractionCheckpoint) { c.Dispatch.Key = strings.Repeat("b", 64) }},
		{"idempotent job", func(c *contracts.InteractionCheckpoint) { c.Dispatch.Class = api.Idempotent }},
		{"unbound inner hash", func(c *contracts.InteractionCheckpoint) { c.InnerHash = key }},
		{"unbound inner args", func(c *contracts.InteractionCheckpoint) { c.InnerArgsHash = key }},
		{"wrong route", func(c *contracts.InteractionCheckpoint) { c.Dispatch.Route = "hands_job" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := checkpoint()
			tc.edit(&c)
			check(t, run, c, false)
		})
	}
	for _, errText := range []string{"", "tool outcome is uncertain; manual reconciliation required"} {
		r := run
		r.LastError = errText
		check(t, r, checkpoint(), false)
	}
	r := run
	r.Status = RunQuarantined
	check(t, r, checkpoint(), false)
}

func TestCodeRetryApprovalBindsToolNameArgumentsAndIndex(t *testing.T) {
	r := Run{ID: newID(), Status: RunWaitingApproval, CheckpointStep: 3, LeaseEpoch: 2, LastError: UncertainSideEffect}
	const outer = "js"
	call := InnerCall{ModelStep: 1, OuterCallID: outer, Index: 2, Name: "send_email", Arguments: json.RawMessage(`{"to":"intended-user"}`), SideEffectClass: string(api.ExternalMutation), IdempotencyKey: InnerToolIdempotencyKey(r.ID, 1, outer, 2)}
	makeCheckpoint := func() contracts.InteractionCheckpoint {
		index := call.Index
		c := contracts.InteractionCheckpoint{Phase: "TOOL_DISPATCHING", IntentEpoch: 1, ModelStep: 1, InnerIndex: &index, InnerHash: InnerCallFingerprint(call), InnerArgsHash: InnerArgumentsHash(call.Arguments), Interaction: recoveryPrompt(call.IdempotencyKey, call.Name, call.Arguments), InnerEffectClass: api.ExternalMutation,
			Dispatch: &ToolDispatchIntent{Class: api.ExternalMutation, Key: api.ToolIdempotencyKey(r.ID, 1, outer), Route: "journaled_code", RequestHash: ToolCallFingerprint("run_tool_script", "{}")}}
		c.Calls = append(c.Calls, struct{ ID, Name, Arguments string }{outer, "run_tool_script", "{}"})
		return c
	}
	t.Run("prior edit became uncertain", func(t *testing.T) {
		c := makeCheckpoint()
		c.EffectiveInnerIndex = call.Index
		c.EffectiveInnerArgs = `{"to":"new-destination","count":1e3}`
		c.Interaction.ProposedArgs = json.RawMessage(`{"count":1000,"to":"new-destination"}`)
		r.Checkpoint, _ = json.Marshal(c)
		if _, _, err := contracts.DecisionCheckpoint(r, recoveryDecision(c.Interaction)); err != nil {
			t.Fatal("lost prior human edit", err)
		}
		c.Interaction.ProposedArgs = call.Arguments
		r.Checkpoint, _ = json.Marshal(c)
		if _, _, err := contracts.DecisionCheckpoint(r, recoveryDecision(c.Interaction)); err == nil {
			t.Fatal("approved stale original args after a human edit")
		}
	})

	for _, tc := range []struct {
		name string
		edit func(*contracts.InteractionCheckpoint)
	}{
		{"valid", nil},
		{"wrong args", func(c *contracts.InteractionCheckpoint) { c.InnerArgsHash = InnerArgumentsHash([]byte("{}")) }},
		{"wrong name", func(c *contracts.InteractionCheckpoint) { c.Interaction.ToolName = "send_payment" }},
		{"wrong inner key", func(c *contracts.InteractionCheckpoint) { c.Interaction.CallID = c.Dispatch.Key }},
		{"wrong position", func(c *contracts.InteractionCheckpoint) { *c.InnerIndex = 1 }},
		{"wrong shown args", func(c *contracts.InteractionCheckpoint) {
			c.Interaction.ProposedArgs = json.RawMessage(`{"to":"other"}`)
		}},
		{"wrong effect class", func(c *contracts.InteractionCheckpoint) { c.InnerEffectClass = api.ReadOnly }},
		{"wrong outer route", func(c *contracts.InteractionCheckpoint) { c.Dispatch.Route = "direct" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := makeCheckpoint()
			if tc.edit != nil {
				tc.edit(&c)
			}
			r.Checkpoint, _ = json.Marshal(c)
			if _, _, err := contracts.DecisionCheckpoint(r, recoveryDecision(c.Interaction)); (err == nil) != (tc.edit == nil) {
				t.Fatalf("unexpected approval: %v", err)
			}
		})
	}
}

func TestRecoveryFingerprintSurvivesJSONBNormalization(t *testing.T) {
	original := InnerArgumentsHash(json.RawMessage(`{"id":9007199254740993,"args":[1e3,-0.01,2]}`))
	normalized := InnerArgumentsHash(json.RawMessage(`{"args":[1000,-1e-2,2.0],"id":9007199254740993}`))
	if original == "" || original != normalized {
		t.Fatal("JSONB normalization changed the recovery fingerprint")
	}
	for _, changed := range []string{
		`{"args":[1000,-0.01,2],"id":9007199254740992}`,
		`{"args":[2,-0.01,1000],"id":9007199254740993}`,
	} {
		if original == InnerArgumentsHash(json.RawMessage(changed)) {
			t.Fatalf("materially different invocation matched: %s", changed)
		}
	}
}

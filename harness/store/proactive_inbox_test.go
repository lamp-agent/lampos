package store

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

type inboxRepository interface {
	runRepository
	ProactiveInboxStore
	InboxMetricsStore
}

func TestMemoryProactiveInbox(t *testing.T) {
	m := NewMemory()
	exerciseProactiveInbox(t, m, m)
}

func TestPostgresProactiveInbox(t *testing.T) {
	a, b := isolatedDispatchPools(t)
	exerciseProactiveInbox(t, a, b)
}

func exerciseProactiveInbox(t *testing.T, a, b inboxRepository) {
	t.Helper()
	ctx := t.Context()
	owner := api.Scope{TenantID: "inbox", UserID: newID()}
	_, s, err := a.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	claim := func(origin string) Run {
		t.Helper()
		r, err := a.CreateRun(ctx, Run{Owner: owner, SessionID: s.ID, Origin: origin, Input: json.RawMessage(`{"Text":"report"}`)})
		if err != nil {
			t.Fatal(err)
		}
		current, err := b.ClaimRun(ctx, "worker", time.Minute)
		if err != nil || current == nil || current.ID != r.ID {
			t.Fatalf("claim: %+v %v", current, err)
		}
		return *current
	}
	only := func(status string) api.ProactiveInboxItem {
		t.Helper()
		items, err := b.ListInbox(ctx, owner, status, 0)
		if err != nil || len(items) != 1 {
			t.Fatalf("list %s: %+v %v", status, items, err)
		}
		return items[0]
	}
	proposal := api.ProactiveInboxItem{
		Title: "Reply to Sam", Summary: "Sam asked for an update", AgentVersion: s.AgentVersion,
		Status: api.InboxPendingApproval, ActionKind: "connector_action", TargetConnector: "mail",
		TargetAccountLabel: "work", ForegroundPrompt: "Send the approved reply to Sam",
		DraftPayload: json.RawMessage(`{"body":"42 items","counts":[1e2,9007199254740993]}`), SourceEvents: []string{"event-1"},
	}
	step := RunStep{Status: RunCompleted, InboxItem: &proposal}
	first := claim(OriginProactiveCron)
	step.ExpectedHead = 1
	if _, err := a.CommitRunStep(ctx, first, step); !errors.Is(err, api.ErrConflict) {
		t.Fatal("stale head", err)
	}
	step.ExpectedHead = 0
	if _, err := a.CommitRunStep(ctx, first, step); err != nil {
		t.Fatal(err)
	}
	if _, err := a.CommitRunStep(ctx, first, step); !errors.Is(err, ErrStaleLeaseFence) {
		t.Fatal("stale worker retried proposal", err)
	}
	item := only(api.InboxPendingApproval)
	hash, err := api.InboxActionHash(owner, item)
	if err != nil || hash != item.ActionHash || item.Urgency != "NORMAL" || item.SessionID != s.ID ||
		item.AgentID != s.AgentID || item.SourceRunID != first.ID || item.ExpiresAt.Sub(item.CreatedAt) != 72*time.Hour {
		t.Fatal("proposal binding", item, err)
	}
	item.DraftPayload[0], item.SourceEvents[0] = '[', "changed"
	item = only(api.InboxPendingApproval)
	if item.DraftPayload[0] != '{' || item.SourceEvents[0] != "event-1" {
		t.Fatal("mutable proposal")
	}
	for _, foreign := range []api.Scope{{TenantID: "other", UserID: owner.UserID}, {TenantID: owner.TenantID, UserID: "other"}} {
		if items, err := b.ListInbox(ctx, foreign, "", 50); err != nil || len(items) != 0 {
			t.Fatal("foreign list", items, err)
		}
		if _, err := b.GetInboxItem(ctx, foreign, item.ItemID); !errors.Is(err, ErrNotFound) {
			t.Fatal("foreign read", err)
		}
		if _, err := b.DismissInboxItem(ctx, foreign, item.ItemID); !errors.Is(err, ErrNotFound) {
			t.Fatal("foreign dismissal", err)
		}
	}
	approval := func(i api.ProactiveInboxItem) Run {
		t.Helper()
		input, err := json.Marshal(contracts.QueueContent{
			Text: i.ForegroundPrompt,
			InboxApproval: &InboxApproval{ItemID: i.ItemID, ExpectedActionHash: i.ActionHash,
				TargetConnector: i.TargetConnector, TargetAccountLabel: i.TargetAccountLabel},
		})
		if err != nil {
			t.Fatal(err)
		}
		return Run{ID: newID(), Owner: owner, SessionID: s.ID, Origin: OriginUserTurn, Input: input}
	}
	reject := func(i api.ProactiveInboxItem) {
		t.Helper()
		r := approval(i)
		if _, err := a.CreateRun(ctx, r); !errors.Is(err, api.ErrConflict) {
			t.Fatal("unexpected approval", err)
		}
		if _, err := b.GetRun(ctx, owner, r.ID); !errors.Is(err, ErrNotFound) {
			t.Fatal("failed approval created a run", err)
		}
	}
	wrong := item
	wrong.ForegroundPrompt += " and send to Bob"
	reject(wrong)
	wrong = item
	wrong.TargetAccountLabel = "personal"
	reject(wrong)
	wrong = item
	wrong.ActionHash = "different"
	reject(wrong)
	if _, err := b.CommitRunStep(ctx, claim(OriginProactiveCron), step); err != nil {
		t.Fatal(err)
	}
	pending, err := b.ListInbox(ctx, owner, api.InboxPendingApproval, 1)
	if err != nil || len(pending) != 1 || pending[0].ItemID == item.ItemID {
		t.Fatal("latest pending item", pending, err)
	}
	if dismissed, err := a.DismissInboxItem(ctx, owner, pending[0].ItemID); err != nil || dismissed.Status != api.InboxDismissed {
		t.Fatal("dismiss proposal", dismissed, err)
	}
	reject(pending[0])
	proposal.ExpiresAt = time.Now().Add(-time.Hour)
	if _, err := b.CommitRunStep(ctx, claim(OriginProactiveCron), step); err != nil {
		t.Fatal(err)
	}
	expired := only(api.InboxExpired)
	reject(expired)
	if _, err := a.DismissInboxItem(ctx, owner, expired.ItemID); !errors.Is(err, api.ErrConflict) {
		t.Fatal("dismissed expired action", err)
	}
	report := claim(OriginProactiveEventBatch)
	event := harness.SessionEvent{ID: newID(), Role: api.Assistant, Modality: api.Text, Text: "New report"}
	receipt, _ := json.Marshal(map[string]string{"event_id": event.ID})
	_, err = a.CommitRunStep(ctx, report, RunStep{Status: RunCompleted,
		Events: []harness.SessionEvent{event}, Stream: []RunEvent{{Type: "turn.completed", Data: receipt}},
		InboxItem: &api.ProactiveInboxItem{Title: "Update", Summary: event.Text, Status: api.InboxInfoOnly, AgentVersion: s.AgentVersion},
	})
	if err != nil {
		t.Fatal(err)
	}
	info := only(api.InboxInfoOnly)
	reject(info)
	if got, err := b.DismissInboxItem(ctx, owner, info.ItemID); err != nil || got.Status != api.InboxDismissed || got.DecidedAt.IsZero() {
		t.Fatal("dismiss report", got, err)
	}
	claim(OriginUserTurn) // keep the approved foreground run queued
	results := make(chan error, 2)
	for _, db := range []inboxRepository{a, b} {
		request := approval(item)
		go func() {
			_, err := db.CreateRun(ctx, request)
			results <- err
		}()
	}
	success := 0
	for range 2 {
		if err := <-results; err == nil {
			success++
		} else if !errors.Is(err, api.ErrConflict) {
			t.Fatal("concurrent approval", err)
		}
	}
	approved := only(api.InboxApproved)
	if success != 1 || approved.DecidedAt.IsZero() || approved.ApprovalRunID == "" {
		t.Fatal("approval must admit exactly one run", success, approved)
	}
	run, err := b.GetRun(ctx, owner, approved.ApprovalRunID)
	if err != nil || run.Origin != OriginUserTurn || contracts.ContentOf(run).Text != item.ForegroundPrompt {
		t.Fatal("foreground run", run, err)
	}
	if retry, err := a.CreateRun(ctx, run); err != nil || retry.ID != run.ID {
		t.Fatal("idempotent retry", retry, err)
	}
	if _, err := b.DismissInboxItem(ctx, owner, item.ItemID); !errors.Is(err, api.ErrConflict) {
		t.Fatal("dismissed an approved item", err)
	}
	metrics, err := b.InboxMetrics(ctx, owner)
	if err != nil || metrics.Proposed != 3 || metrics.Approved != 1 || metrics.Dismissed != 1 || metrics.Expired != 1 ||
		metrics.InfoOnly != 1 || metrics.AdoptionRate == nil || *metrics.AdoptionRate != 0.5 || metrics.VerifiedRate != nil {
		t.Fatalf("proposal, expiry or report classification: %+v %v", metrics, err)
	}
	edit := "do something else"
	if _, err := a.EditQueue(ctx, owner, s.ID, run.ID, QueuePatch{Text: &edit}); !errors.Is(err, api.ErrConflict) {
		t.Fatal("edited approved prompt", err)
	}
	if _, err := b.PromoteQueue(ctx, owner, s.ID, run.ID); !errors.Is(err, api.ErrConflict) {
		t.Fatal("promoted approved prompt as steer", err)
	}
}

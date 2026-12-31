package engine

import (
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

func TestOnlyCurrentDirectOwnerCanSelectHistory(t *testing.T) {
	const prompt = "Where was Sorrel yesterday UTC?"
	owner := api.Scope{TenantID: "t", UserID: "u"}
	session := harness.Session{ID: "sid", DotID: "dot", Owner: owner, AgentID: "agent"}
	step := runStep{session: session, run: store.Run{Kind: store.KindTurn, Origin: store.OriginUserTurn, SessionID: session.ID, DotID: session.DotID, Owner: owner,
		CreatedAt: time.Date(2025, 3, 1, 0, 1, 0, 0, time.UTC)}, in: RunInput{Text: prompt}}
	m := providers.Message{Role: api.User, TrustLevel: api.TrustedOwner, Parts: []providers.Part{{Text: prompt}}}
	q, ok := step.ownerHistoryQuestion(t.Context(), session, m)
	if !ok || q.Range.From.Format(time.DateOnly) != "2025-02-28" {
		t.Fatal("question not bound to admission clock")
	}
	if _, ok := step.ownerHistoryQuestion(harness.WithUntrustedInterop(t.Context()), session, m); ok {
		t.Fatal("interop selected personal history")
	}
	ambiguous := step
	ambiguous.in.Text = "Where was Sorrel yesterday?"
	unresolved := m
	unresolved.Parts = []providers.Part{{Text: ambiguous.in.Text}}
	if deferred, dated := ambiguous.ownerHistoryQuestion(t.Context(), session, unresolved); !dated || deferred.Range != nil || deferred.IncludeSupersededHistory {
		t.Fatal("missing timezone must select neither current nor historical facts")
	}
	for name, mutate := range map[string]func(*runStep, *harness.Session, *providers.Message){
		"foreign session": func(_ *runStep, s *harness.Session, _ *providers.Message) { s.ID = "other" },
		"foreign tenant":  func(_ *runStep, s *harness.Session, _ *providers.Message) { s.Owner.TenantID = "other" },
		"business":        func(_ *runStep, s *harness.Session, _ *providers.Message) { s.AppID = "app" },
		"group":           func(_ *runStep, s *harness.Session, _ *providers.Message) { s.Topology = "GROUP" },
		"delegated":       func(r *runStep, _ *harness.Session, _ *providers.Message) { r.in.Delegated = true },
		"event": func(r *runStep, _ *harness.Session, _ *providers.Message) {
			r.run.Origin = store.OriginProactiveEventBatch
		},
		"approval": func(r *runStep, _ *harness.Session, _ *providers.Message) {
			r.in.InboxApproval = &store.InboxApproval{}
		},
		"tainted":  func(r *runStep, _ *harness.Session, _ *providers.Message) { r.run.TaintState.IsTainted = true },
		"draft":    func(r *runStep, _ *harness.Session, _ *providers.Message) { r.in.Text = "Something else" },
		"steer":    func(_ *runStep, _ *harness.Session, m *providers.Message) { m.ContinuesTurn = true },
		"summary":  func(_ *runStep, _ *harness.Session, m *providers.Message) { m.CacheBreakpoint = true },
		"external": func(_ *runStep, _ *harness.Session, m *providers.Message) { m.UntrustedSource = "channel" },
		"system":   func(_ *runStep, _ *harness.Session, m *providers.Message) { m.TrustLevel = api.TrustedSystem },
	} {
		r, s, msg := step, session, m
		mutate(&r, &s, &msg)
		if _, ok := r.ownerHistoryQuestion(t.Context(), s, msg); ok {
			t.Errorf("%s selected historical data", name)
		}
	}
}

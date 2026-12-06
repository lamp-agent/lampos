package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/interop"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

type interopRunRepo interface {
	store.Repository
	store.RunStore
	store.TaskJournal
	store.LineageStore
}

func TestInteropRuntimeBusinessDecisions(t *testing.T) {
	db := store.NewMemory()
	s := interopRunService(t, db)
	s.tenantApps = &tenantAppRegistry{apps: map[string]tenantApp{"chat": {appPolicy: appPolicy{ID: "chat", Allowed: []string{api.DefaultAgentID}}, settings: TenantAppConfig{Status: "ACTIVE"}}}}
	ctx := withUntrustedInterop(t.Context())
	c := interop.Caller{Owner: api.Scope{TenantID: "app.chat", UserID: "org-owner"}, AgentID: api.DefaultAgentID, AppID: "chat", ActorID: "sam", ActorType: "HUMAN", Protocol: "mcp"}
	q := interop.Request{Action: interop.Submit, OperationID: strings.Repeat("3", 64), TaskID: "request", Text: "Prepare a review"}
	bot := c
	bot.ActorType = "AGENT"
	for _, hops := range []int{0, 3} {
		bot.BotHopCount = hops
		if _, err := s.interopRun(ctx, bot, q, ""); !errors.Is(err, api.ErrForbidden) {
			t.Fatalf("bot hops %d: %v", hops, err)
		}
	}
	submitted, err := s.interopRun(ctx, c, q, "")
	if err != nil {
		t.Fatal("submit app", err)
	}
	id, sid := submitted.Task.RunID, submitted.Task.SessionID
	room, err := s.interopRoom(ctx, c, sid)
	if err != nil || room.AppID != c.AppID || room.Topology != "DIRECT" || room.ExternalSessionKey == "" {
		t.Fatal("business session", err)
	}
	if retry, err := s.interopRun(ctx, c, q, ""); err != nil || retry.Task.RunID != id {
		t.Fatal("business deduplication", err)
	}
	run, err := db.ClaimRun(ctx, "worker", time.Minute)
	if err != nil || run == nil || run.ID != id || !run.InitiatedBy(api.Participant{ActorID: c.ActorID, ActorType: c.ActorType}) {
		t.Fatal("actor binding", err)
	}
	var in engine.RunInput
	if json.Unmarshal(run.Input, &in) != nil || !in.UntrustedInterop || in.Text != q.Text {
		t.Fatal("business input lost IFC marker")
	}
	prompt := store.Interaction{InteractionID: newUUID(), Kind: store.InteractionHITL, CallID: "review", ToolName: "review", AllowedDecisions: []string{store.Approve, store.Reject}, ProposedArgs: json.RawMessage(`{"text":"private"}`)}
	cp, _ := json.Marshal(map[string]any{"interaction": prompt})
	data, _ := json.Marshal(prompt)
	if _, err := db.CommitRunStep(ctx, *run, store.RunStep{Status: store.RunWaitingApproval, Checkpoint: cp, Stream: []store.RunEvent{{Type: "agent.interaction.hitl_required", Data: data}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Ingress(ctx, store.ExternalMessage{AppID: c.AppID, Owner: c.Owner, Participant: api.Participant{ActorID: "pat", DisplayName: "Pat", ActorType: c.ActorType}, AgentID: c.AgentID, SessionID: sid, ExternalMessageID: newUUID(), DeliveryMode: store.IngestOnly, Text: "Hello"}); err != nil {
		t.Fatal("member", err)
	}
	member := c
	member.ActorID = "pat"
	if _, err := s.interopRoom(ctx, member, sid); err != nil {
		t.Fatal("fixture membership", err)
	}
	control := interop.Request{TaskID: q.TaskID, SessionID: sid, Decision: interop.Decision{InteractionID: prompt.InteractionID, CallID: prompt.CallID, Decision: store.Reject}}
	wrongType := c
	wrongType.ActorType = "AGENT"
	missingApp := c
	missingApp.AppID = ""
	wrongAgent := c
	wrongAgent.AgentID = "another"
	for _, other := range []interop.Caller{member, wrongType, missingApp, wrongAgent} {
		for _, action := range []string{interop.Get, interop.Events, interop.Respond, interop.Cancel} {
			control.Action = action
			if _, err := s.interopRun(ctx, other, control, id); err == nil {
				t.Fatalf("other actor or agent accepted for %s", action)
			}
		}
	}
	control.Action = interop.Get
	if waiting, err := s.interopRun(ctx, c, control, id); err != nil || waiting.Task.Status != string(store.RunWaitingApproval) || !strings.Contains(string(waiting.Task.Interaction), prompt.InteractionID) {
		t.Fatal("HITL", err)
	} else {
		var challenge store.Interaction
		if json.Unmarshal(waiting.Task.Interaction, &challenge) != nil || len(challenge.ProposedArgs) != 0 || len(challenge.AllowedDecisions) != 1 || challenge.AllowedDecisions[0] != store.Reject {
			t.Fatal("untrusted caller saw private arguments or unusable actions")
		}
	}
	if trusted, err := s.interopRun(t.Context(), c, control, id); err != nil || !strings.Contains(string(trusted.Task.Interaction), "private") || !strings.Contains(string(trusted.Task.Interaction), store.Approve) {
		t.Fatal("trusted caller lost its actionable challenge", err)
	}
	control.Action = interop.Respond
	control.Decision.Decision = store.Approve
	if _, err := s.interopRun(ctx, c, control, id); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("untrusted approval: %v", err)
	}
	control.Decision.Decision = store.Reject
	if rejected, err := s.interopRun(ctx, c, control, id); err != nil || rejected.Task.Status != string(store.RunQueued) {
		t.Fatal("reject", err)
	}
	control.Action = interop.Cancel
	if canceled, err := s.interopRun(ctx, c, control, id); err != nil || canceled.Task.Status != string(store.RunCanceled) {
		t.Fatal("cancel", err)
	}
	delete(s.tenantApps.apps, "chat")
	control.Action = interop.Get
	if _, err := s.interopRun(ctx, c, control, id); err == nil {
		t.Fatal("revoked app accepted")
	}
	s.roles = Roles{Gateway: true}
	if _, err := s.interopRun(ctx, c, q, ""); !errors.Is(err, errWorkbenchUnavailable) {
		t.Fatal("gateway executed runtime operation")
	}
}

func interopRunService(t *testing.T, db interopRunRepo) *service {
	t.Helper()
	// Hold background claims while exercising the real lease, journal, and
	// decision transactions on each side of an explicit worker handover.
	h, err := engine.NewProfileFixture(engine.Config{Store: db, Durable: evalWorkQueue{db}, Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
		return providers.Loopback{}, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.Close)
	return &service{roles: Roles{Harness: true}, repo: db, runs: db, kernel: h}
}

func TestInteropRuntimeTask(t *testing.T) {
	t.Run("memory", func(t *testing.T) { exerciseInteropTask(t, store.NewMemory()) })
	t.Run("postgres", func(t *testing.T) { exerciseInteropTask(t, store.NewPostgres(interopPolicyDB(t))) })
}

func exerciseInteropTask(t *testing.T, db interopRunRepo) {
	t.Helper()
	s := interopRunService(t, db)
	ctx := withUntrustedInterop(t.Context())
	c := interop.Caller{Owner: api.Scope{TenantID: "interop", UserID: "owner"}, AgentID: api.DefaultAgentID, Protocol: "a2a"}
	if _, _, err := db.EnsureDot(ctx, c.Owner); err != nil {
		t.Fatal(err)
	}
	q := interop.Request{Action: interop.Submit, OperationID: strings.Repeat("1", 64), TaskID: "task", Text: "Plan a trip"}
	submitted, err := s.interopRun(ctx, c, q, "")
	if err != nil {
		t.Fatal("submit", err)
	}
	id, sid := submitted.Task.RunID, submitted.Task.SessionID
	if same, err := s.interopRun(ctx, c, q, ""); err != nil || same.Task.RunID != id || same.Task.SessionID != sid {
		t.Fatalf("retry: %v", err)
	}
	worker, err := db.ClaimRun(ctx, "first", time.Minute)
	if err != nil || worker == nil || worker.ID != id {
		t.Fatal("claim", err)
	}
	var in engine.RunInput
	if json.Unmarshal(worker.Input, &in) != nil || !in.UntrustedInterop || in.Text != q.Text {
		t.Fatal("lost user text or IFC marker")
	}
	for i := 0; i < 67; i++ {
		if err := db.AppendRunEvent(ctx, *worker, store.RunEvent{Type: "tool.result", Data: json.RawMessage(`{"tool_name":"lookup","result":"private detail"}`)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.AppendRunEvent(ctx, *worker, store.RunEvent{Type: "assistant.thinking.delta", Data: json.RawMessage(`{"text":"private thought"}`)}); err != nil {
		t.Fatal(err)
	}
	prompt := store.Interaction{InteractionID: newUUID(), Kind: store.InteractionAsk, CallID: "ask", ToolName: "ask_user", Question: store.Question{Question: "Which city?", AllowFreeform: true}}
	cp, _ := json.Marshal(map[string]any{"interaction": prompt})
	question, _ := json.Marshal(prompt)
	if _, err := db.CommitRunStep(ctx, *worker, store.RunStep{Status: store.RunWaitingUserInput, Checkpoint: cp, Stream: []store.RunEvent{{Type: "agent.interaction.ask_user", Data: question}}}); err != nil {
		t.Fatal("ask", err)
	}
	query := interop.Request{TaskID: q.TaskID, SessionID: sid, Action: interop.Get, HistoryLength: 10}
	get, err := s.interopRun(ctx, c, query, id)
	if err != nil || get.Task.Status != string(store.RunWaitingUserInput) || get.Task.AfterSeq == 0 || len(get.Task.History) != 2 || get.Task.History[0].Text != q.Text || get.Task.History[1].Text != "Which city?" || !strings.Contains(string(get.Task.Interaction), prompt.InteractionID) {
		t.Fatalf("waiting: history=%d status=%s err=%v", len(get.Task.History), get.Task.Status, err)
	}
	stream := interop.Request{TaskID: q.TaskID, SessionID: sid, Action: interop.Events}
	pages, tools := 0, 0
	for {
		page, err := s.interopRun(ctx, c, stream, id)
		if err != nil || len(page.Events) == 0 || len(page.Events) > 64 {
			t.Fatal("page", err)
		}
		pages++
		for _, e := range page.Events {
			if e.Seq <= stream.After || strings.Contains(e.Text, "private") || strings.Contains(e.Type, "thinking") {
				t.Fatal("out-of-order or private event")
			}
			stream.After = e.Seq
			if e.Type == "tool.result" {
				tools++
			}
		}
		if page.Task.AfterSeq != stream.After {
			t.Fatal("wrong page cursor")
		}
		if !page.More {
			break
		}
	}
	if pages != 2 || tools != 67 || stream.After != get.Task.AfterSeq {
		t.Fatalf("pages=%d tools=%d after=%d latest=%d", pages, tools, stream.After, get.Task.AfterSeq)
	}
	for _, runID := range []string{id, ""} {
		jq := store.TaskJournalQuery{SessionID: sid, RunID: runID, Resources: true, Limit: 100}
		resources, err := db.ListTaskJournal(ctx, c.Owner, jq)
		if err != nil || len(resources) != 67 || resources[0].RunID != id {
			t.Fatal("resource filtering", err)
		}
		foreign := c.Owner
		foreign.TenantID = "another"
		if _, err := db.ListTaskJournal(ctx, foreign, jq); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("ownership: %v", err)
		}
	}
	decision := interop.Request{Action: interop.Respond, TaskID: q.TaskID, SessionID: sid, Decision: interop.Decision{InteractionID: prompt.InteractionID, CallID: "stale", Decision: store.Respond, Freeform: "Oslo"}}
	if _, err := s.interopRun(ctx, c, decision, id); err == nil {
		t.Fatal("stale call accepted")
	}
	decision.Decision.CallID = prompt.CallID
	for i := 0; i < 2; i++ {
		after, err := s.interopRun(ctx, c, decision, id)
		if err != nil || after.Task.Status != string(store.RunQueued) || after.Task.Interaction != nil {
			t.Fatalf("resolve: %s %v", after.Task.Status, err)
		}
	}
	next, err := db.ClaimRun(ctx, "second", time.Minute)
	if err != nil || next == nil || next.ID != id || next.LeaseEpoch <= worker.LeaseEpoch {
		t.Fatal("reclaim", err)
	}
	if _, err = db.CommitRunStep(ctx, *next, store.RunStep{Status: store.RunCompleted,
		Checkpoint: json.RawMessage(`{"OriginSeq":1,"WindowSeqs":[1,2]}`),
		Events:     []harness.SessionEvent{{ID: newUUID(), Role: api.User, Modality: api.Text, Text: "Edited trip"}, {ID: newUUID(), Role: api.Assistant, Modality: api.Text, Text: "Done"}},
		Stream:     []store.RunEvent{{Type: "turn.completed", Data: json.RawMessage(`{"text":"Done"}`)}}}); err != nil {
		t.Fatal("finish", err)
	}
	stream.HistoryLength = 4
	last, err := s.interopRun(ctx, c, stream, id)
	if err != nil || last.More || len(last.Events) == 0 || last.Events[0].Seq <= stream.After || last.Task.Status != string(store.RunCompleted) || last.Task.Text != "Done" || len(last.Task.History) != 4 || last.Task.History[2].Text != "Oslo" || last.Task.History[3].Role != "agent" {
		t.Fatalf("resume: history=%d status=%s err=%v", len(last.Task.History), last.Task.Status, err)
	}
	if last.Task.History[0].Text != "Edited trip" {
		t.Fatal("history returned admission text instead of the committed edit")
	}
	q.OperationID, q.TaskID, q.SessionID = strings.Repeat("2", 64), "other", sid
	other, err := s.interopRun(ctx, c, q, "")
	if err != nil || other.Task.RunID == id {
		t.Fatal("second run", err)
	}
	q.Action = interop.Cancel
	canceled, err := s.interopRun(ctx, c, q, other.Task.RunID)
	if err != nil || canceled.Task.Status != string(store.RunCanceled) {
		t.Fatal("cancel", err)
	}
	stream.After, stream.HistoryLength = last.Task.AfterSeq, 1
	tail, err := s.interopRun(ctx, c, stream, id)
	if err != nil || len(tail.Events) != 0 || tail.More || len(tail.Task.History) != 1 || tail.Task.History[0].Text != "Done" {
		t.Fatal("unrelated turn leaked", err)
	}
	rewound, err := db.RewindSession(ctx, c.Owner, sid, 1)
	if err != nil {
		t.Fatal("rewind", err)
	}
	if _, err := s.interopRun(ctx, c, query, id); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("rewound history returned: %v", err)
	}
	if _, err := db.AppendEvent(ctx, harness.SessionEvent{ID: newUUID(), Owner: c.Owner, SessionID: sid, DotID: rewound.DotID, Role: api.User, Modality: api.Text, Text: "New branch", ExpectedLineageRevision: &rewound.LineageRevision}, rewound.LastSeq); err != nil {
		t.Fatal("new branch", err)
	}
	if _, err := s.interopRun(ctx, c, stream, id); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("old task revived by new sequence: %v", err)
	}
}

func TestInteropRuntimeHistoryWireBudget(t *testing.T) {
	msgs := []interop.Message{{Role: "user", Text: strings.Repeat("<", 256)}, {Role: "agent", Text: "Summary"}, {Role: "user", Text: "Thanks"}}
	raw, _ := json.Marshal(msgs[1:])
	if got := interopHistoryTail(msgs, len(raw)); len(got) != 2 || got[0] != msgs[1] || got[1] != msgs[2] {
		t.Fatal("last complete messages did not fit exact budget")
	}
	if got := interopHistoryTail(msgs, len(raw)-1); len(got) != 1 || got[0] != msgs[2] {
		t.Fatal("history exceeded encoded budget")
	}
}

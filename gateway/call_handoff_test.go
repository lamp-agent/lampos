package gateway

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lamp-agent/lampos/providers"
)

type handoffReader struct {
	providers.Loopback
	calls   atomic.Int32
	wait    chan struct{}
	release chan struct{}
}

func (m *handoffReader) Stream(ctx context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	m.calls.Add(1)
	last := req.Messages[len(req.Messages)-1]
	if last.Parts[0].Text == "hold for queue test" {
		close(m.wait)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-m.release:
			return emit(providers.ChatDelta{Text: "done", FinishReason: "stop"})
		}
	}
	for _, d := range req.Tools {
		if d.Name != "ask_user" {
			return errors.New("handoff expanded tool authority")
		}
	}
	if last.Role != api.User || last.TrustLevel != api.UntrustedExternal || last.UntrustedSource != "call_handoff" ||
		!strings.Contains(last.Parts[0].Text, "prepare my notes") || !strings.Contains(last.Parts[0].Text, "lamp_untrusted_data_") {
		return errors.New("lost handoff provenance")
	}
	for _, msg := range req.Messages {
		for _, part := range msg.Parts {
			if strings.Contains(part.Text, "private call transcript") {
				return errors.New("media history entered the target session")
			}
		}
	}
	return emit(providers.ChatDelta{Text: "private notes", FinishReason: "stop"})
}

type handoffDB interface {
	store.Repository
	store.RunStore
	store.WorkbenchHistoryStore
	contracts.LineageStore
	contracts.TurnQueueStore
}

func TestCallHandoffSplitGateway(t *testing.T) {
	openPerimeterAudit(t)
	t.Run("memory", func(t *testing.T) {
		db := store.NewMemory()
		exerciseCallHandoff(t, db, db.AgentRegistry())
	})
	t.Run("postgres", func(t *testing.T) {
		db := store.NewPostgres(interopPolicyDB(t))
		exerciseCallHandoff(t, db, db.AgentRegistry())
	})
}

func exerciseCallHandoff(t *testing.T, db handoffDB, agents engine.AgentRegistry) {
	ctx := t.Context()
	dot, primary, err := db.EnsureDot(ctx, studioOwner)
	if err != nil {
		t.Fatal(err)
	}
	task, err := harness.Manual(dot, newUUID(), harness.Task)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.CreateTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	appendEvent := func(role api.Role, mode api.Modality, call *harness.CallTurn) harness.SessionEvent {
		t.Helper()
		id := newUUID()
		if call != nil {
			id = contracts.CallEventID(primary.ID, call.CallID, call.TurnID, role)
		}
		row, err := db.AppendEvent(ctx, harness.SessionEvent{ID: id, Owner: studioOwner, SessionID: primary.ID, DotID: dot.ID,
			Call: call, Role: role, Modality: mode, Text: "private call transcript"}, primary.LastSeq)
		if err != nil {
			t.Fatal(err)
		}
		primary.LastSeq = row.Seq
		return row
	}
	ordinary := appendEvent(api.User, api.Text, nil)
	source := appendEvent(api.User, api.VideoCall, &harness.CallTurn{CallID: newUUID(), TurnID: "turn-1"})
	answer := appendEvent(api.Assistant, api.VideoCall, source.Call)
	reader := &handoffReader{wait: make(chan struct{}), release: make(chan struct{})}
	kernel, err := engine.New(engine.Config{Store: db, Durable: db, Agents: agents, RunPollInterval: 15 * time.Millisecond,
		Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return reader, nil }})
	if err != nil {
		t.Fatal(err)
	}
	defer kernel.Close()
	defer func() {
		select {
		case <-reader.release:
		default:
			close(reader.release)
		}
	}()
	token := strings.Repeat("r", 32)
	runtime := &service{roles: Roles{Harness: true}, config: Config{internalOnly: true}, repo: db, runs: db, workbenchHistory: db, internalToken: token, kernel: kernel}
	back := httptest.NewServer(runtime.handler(func() bool { return true }))
	defer back.Close()
	brain, err := newBrainClient(back.URL, token)
	if err != nil {
		t.Fatal(err)
	}
	edge := &service{roles: Roles{Gateway: true}, access: studioAccess(), brain: brain}
	defer edge.close()
	front := httptest.NewServer(edge.handler(func() bool { return true }))
	defer front.Close()
	owner := splitAgentClient{t, front.URL, "owner"}
	const preview = agentAPIPrefix + "/call-handoffs/preview"
	const confirm = agentAPIPrefix + "/call-handoffs/confirm"
	receipt := func(id string) string { return agentAPIPrefix + "/runs/" + id + "/call-handoff" }
	draft := func(e harness.SessionEvent) api.CallTaskRequest {
		return api.CallTaskRequest{
			CallTask: api.CallTask{SourceSessionID: primary.ID, SourceEventID: e.ID, SourceSeq: e.Seq, SessionID: task.ID},
			Text:     "prepare my notes"}
	}
	requestAPI(t, front.Config.Handler, "POST", confirm, "", "", "", 401)
	owner.request("POST", preview, "", map[string]any{"call_id": source.Call.CallID, "modality": "VIDEO_CALL"}, nil, 400)
	for _, e := range []harness.SessionEvent{ordinary, answer} {
		owner.request("POST", preview, "", draft(e), nil, 404)
	}
	req := draft(source)
	owner.request("POST", confirm, "", req, nil, 400)
	var p api.CallTaskReceipt
	owner.request("POST", preview, "", req, &p, 200)
	if p.Transcript != source.Text || p.Text != req.Text || p.CallID != source.Call.CallID || p.TurnID != source.Call.TurnID ||
		p.Modality != api.VideoCall || p.AgentID != task.AgentID || p.RunID != "" || !p.ConfirmedAt.IsZero() || len(p.ActionHash) != 64 {
		t.Fatal("incorrect preview")
	}
	req.ExpectedActionHash = p.ActionHash
	changed := req
	changed.Text += " and send"
	owner.request("POST", confirm, "", changed, nil, 409)
	if list, err := db.ListRuns(ctx, studioOwner, task.ID, 10); err != nil || len(list) != 0 || reader.calls.Load() != 0 {
		t.Fatal("work started before confirmation")
	}
	var started api.CallTaskReceipt
	owner.request("POST", confirm, "", req, &started, 202)
	if started.RunID == "" || started.ActionHash != p.ActionHash || started.ConfirmedAt.IsZero() {
		t.Fatal("missing confirmation")
	}
	owner.verifyTurns(agentRunReceipt{Run: started.RunID, Session: task.ID}, "private notes")
	owner.request("POST", confirm, "", changed, nil, 409)
	var finished, retry api.CallTaskReceipt
	owner.request("GET", receipt(started.RunID), "", nil, &finished, 200)
	owner.request("POST", confirm, "", req, &retry, 202)
	if finished.Status != string(store.RunCompleted) || finished.ResultEventID == "" || !finished.ConfirmedAt.Equal(started.ConfirmedAt) ||
		retry.RunID != started.RunID || retry.ResultEventID != finished.ResultEventID || reader.calls.Load() != 1 {
		t.Fatal("missing or repeated task")
	}
	events, err := db.History(ctx, studioOwner, task.ID, 0, 16)
	if err != nil || len(events) != 2 || events[0].DataSource(task) != "call_handoff" ||
		events[1].ID != finished.ResultEventID || events[1].Seq != finished.ResultSeq {
		t.Fatal("result did not match an active event")
	}
	for _, who := range []string{"other-user", "other-tenant"} {
		other := splitAgentClient{t, front.URL, who}
		other.request("POST", preview, "", draft(source), nil, 404)
		other.request("POST", confirm, "", req, nil, 404)
		other.request("GET", receipt(started.RunID), "", nil, nil, 404)
	}
	pending := draft(appendEvent(api.User, api.AudioCall, &harness.CallTurn{CallID: newUUID(), TurnID: "audio"}))
	var stale api.CallTaskReceipt
	owner.request("POST", preview, "", pending, &stale, 200)
	if stale.Modality != api.AudioCall {
		t.Fatal("incorrect source modality")
	}
	pending.ExpectedActionHash = stale.ActionHash
	// A real queued task cannot be edited into another instruction or
	// promoted into another run as a trusted owner-authored steer.
	busy, err := kernel.SubmitRun(ctx, studioOwner, task.ID, "busy", engine.TurnInput{Text: "hold for queue test"})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-reader.wait:
	case <-time.After(10 * time.Second):
		t.Fatal("worker did not start")
	}
	owner.request("GET", receipt(busy.ID), "", nil, nil, 404)
	queued := draft(appendEvent(api.User, api.AudioCall, &harness.CallTurn{CallID: newUUID(), TurnID: "queued"}))
	var previewed, accepted api.CallTaskReceipt
	owner.request("POST", preview, "", queued, &previewed, 200)
	queued.ExpectedActionHash = previewed.ActionHash
	owner.request("POST", confirm, "", queued, &accepted, 202)
	altered := "replace approved content"
	if _, err := db.EditQueue(ctx, studioOwner, task.ID, accepted.RunID, contracts.QueuePatch{Text: &altered}); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("edited approved task: %v", err)
	}
	if _, err := db.PromoteQueue(ctx, studioOwner, task.ID, accepted.RunID); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("promoted handoff: %v", err)
	}
	if _, err := db.RewindSession(ctx, studioOwner, primary.ID, ordinary.Seq); err != nil {
		t.Fatal(err)
	}
	close(reader.release)
	deadline := time.Now().Add(15 * time.Second)
	for {
		queuedRun, err := db.GetRun(ctx, studioOwner, accepted.RunID)
		if err != nil {
			t.Fatal(err)
		}
		if queuedRun.Status == store.RunFailed {
			break
		}
		if queuedRun.Status == store.RunCompleted || time.Now().After(deadline) {
			t.Fatalf("hidden call launched task: %s", queuedRun.Status)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if reader.calls.Load() != 2 {
		t.Fatal("rewound task reached model")
	}
	if _, err := kernel.SubmitRun(ctx, studioOwner, task.ID, stale.ActionHash, engine.TurnInput{Text: pending.Text, CallHandoff: &stale.CallHandoff}); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("store accepted stale source: %v", err)
	}
	owner.request("POST", confirm, "", pending, nil, 404)
	owner.request("GET", receipt(started.RunID), "", nil, nil, 404)
	owner.request("POST", confirm, "", req, nil, 404)
}

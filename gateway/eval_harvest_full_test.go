package gateway

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/canvas"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/harvester"
	"github.com/lamp-agent/lampos/gateway/agenteval"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

func TestHarvestPreservesExecutedBlueprintAfterPublication(t *testing.T) {
	ctx := t.Context()
	f := newEvalHTTPFixture(t)
	catalog := f.repo.AgentRegistry()
	const id = "release-editor"
	first := registry.Version{SystemPrompt: "Summarize the review. Contact test@example.org."}
	if _, err := catalog.Create(ctx, f.owner, registry.Definition{ID: id, Archetype: registry.Companion, Visibility: registry.Private}, first); err != nil {
		t.Fatal(err)
	}
	if _, err := catalog.Install(ctx, f.owner, id, registry.InstallOptions{CustomPersonaOverride: "Short sentences."}); err != nil {
		t.Fatal(err)
	}
	room, err := f.repo.OpenAgentSession(ctx, f.owner, id, "")
	if err != nil {
		t.Fatal(err)
	}
	a := canvas.Actor{ID: f.owner.UserID, AgentID: id, AgentVersion: 1, Type: canvas.User}
	doc, err := f.repo.WriteCanvas(ctx, f.owner, room.ID, a, canvas.Edit{Action: "create", CanvasID: newUUID(), OperationID: newUUID(), Title: "Draft", Kind: "markdown", Content: "budget 75 from test@example.org"})
	if err != nil {
		t.Fatal(err)
	}
	h, err := engine.New(engine.Config{Store: f.repo, Agents: catalog, Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
		return providers.Loopback{}, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	if err = h.RunTurn(ctx, f.owner, room.ID, engine.TurnInput{Text: "Review the budget."}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := f.repo.WriteCanvas(ctx, f.owner, room.ID, a, canvas.Edit{Action: "update", CanvasID: doc.ID, OperationID: newUUID(), BaseRevision: 1, Content: "future answer"}); err != nil {
		t.Fatal(err)
	}
	if _, err := catalog.Publish(ctx, f.owner, id, registry.Version{SystemPrompt: "Replacement instructions."}, 1); err != nil {
		t.Fatal(err)
	}
	body, _ := json.Marshal(map[string]string{"session_id": room.ID})
	raw := evalHTTP(t, f.edge, "POST", "/v1/eval/harvest", f.alice, body, 200)
	var c eval.Case
	var in agenteval.ReplayInput
	if err := json.Unmarshal(raw, &c); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(c.Input, &in); err != nil {
		t.Fatal(err)
	}
	if in.Agent == nil || in.Agent.AgentID != id || in.Agent.AgentVersion != 1 || in.Agent.Persona != "Short sentences." || !strings.Contains(in.Agent.SystemPrompt, "Summarize the review") || len(in.Canvas) != 1 || in.Canvas[0].Revision != 1 {
		t.Fatal(in.State)
	}
	for _, private := range []string{doc.ID, "test@example.org", "future answer", "Replacement instructions."} {
		if strings.Contains(string(raw), private) {
			t.Fatal("harvest exposed " + private)
		}
	}
	events, err := f.repo.History(ctx, f.owner, room.ID, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	public, _ := json.Marshal(publicEvents(events))
	if strings.Contains(string(public), "lamp_eval_agent") || strings.Contains(string(public), "Summarize the review") {
		t.Fatal("public history exposed private provenance")
	}
	var observed string
	fixture := evalModelScript{stream: func(_ context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		b, _ := json.Marshal(r.Messages)
		observed = string(b)
		return evalSay(emit, "Review the budget.")
	}}
	d, err := NewTrialDriver(TrialOptions{})
	if err != nil {
		t.Fatal(err)
	}
	res, err := d.WithChatFixture("review-fixture", fixture).RunEpisode(ctx, eval.EpisodeRequest{Input: c.Input})
	if err != nil || string(res.Output) != `"Review the budget."` {
		t.Fatal(string(res.Output), err)
	}
	for _, want := range []string{"Summarize the review", "Short sentences.", "budget 75", "canvas-1"} {
		if !strings.Contains(observed, want) {
			t.Fatalf("missing %q in observed projection", want)
		}
	}
}

func TestHarvestReplaysAttributedTurnsAndPlan(t *testing.T) {
	ctx := t.Context()
	o := api.Scope{TenantID: "t-harvest", UserID: "u-harvest"}
	p1 := &api.Participant{ActorID: "actor-421", DisplayName: "Alexandra", ActorType: "HUMAN"}
	p2 := &api.Participant{ActorID: "actor-422", DisplayName: "Dakota", ActorType: "HUMAN"}
	source := capturedTrace{Owner: o, SessionID: "source-room", Participants: []*api.Participant{p1, p2}, History: []harvester.Message{{Role: api.User, Text: "Alexandra tagged Dakota"}}, Prompt: "Did Alexandra tag Dakota?", Answer: "speaker-1 tagged speaker-2", State: harvester.State{Plan: &harvester.Plan{Revision: 3, Goal: "Review sprint", Items: []harvester.PlanItem{{ID: "original-entry", Title: "Review spending", Status: "pending", Required: true}}}}}
	c, err := harvester.HarvestSessionToCase(ctx, source.SessionID, harvester.Options{Owner: o, Source: source})
	if err != nil {
		t.Fatal(err)
	}
	raw := string(c.Input)
	for _, name := range []string{"actor-421", "actor-422", "Alexandra", "Dakota", "original-entry"} {
		if strings.Contains(raw, name) {
			t.Fatal("exported private identifier", name)
		}
	}
	var planSeen, both bool
	m := evalModelScript{stream: func(_ context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		speakers := map[string]bool{}
		for _, msg := range r.Messages {
			for _, part := range msg.Parts {
				var attributed struct {
					Speaker harvester.Speaker
					Body    string
				}
				if json.Unmarshal([]byte(part.Text), &attributed) == nil && attributed.Body != "" {
					speakers[attributed.Speaker.Alias] = true
				}
				if strings.Contains(part.Text, `<active_plan revision="3">`) && strings.Contains(part.Text, "Review sprint") {
					planSeen = true
				}
			}
		}
		both = speakers["speaker-1"] && speakers["speaker-2"]
		return evalSay(emit, "speaker-1 tagged speaker-2")
	}}
	d, err := NewTrialDriver(TrialOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = d.WithChatFixture("group-fixture", m).RunEpisode(ctx, eval.EpisodeRequest{Input: c.Input}); err != nil || !planSeen || !both {
		t.Fatalf("replay plan %v, speakers %v: %v", planSeen, both, err)
	}
}

type capturedTrace harvester.Trace

func (c capturedTrace) LoadEvalTrace(context.Context, api.Scope, string) (harvester.Trace, error) {
	return harvester.Trace(c), nil
}

func TestHarvestUsesCommittedTriggerInBusyRoom(t *testing.T) {
	ctx := t.Context()
	db := store.NewMemory()
	o := api.Scope{TenantID: "t-harvest", UserID: "u-harvest"}
	_, room, err := db.EnsureDot(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	rows := []harness.SessionEvent{{Role: api.User, Text: "trigger"}, {Role: api.User, Text: "unanswered bystander"}, {Role: api.Assistant, Text: "trigger result", Tool: json.RawMessage(`{"lamp_eval_origin_seq":1}`)}, {Role: api.Assistant, Text: "unrelated alert", Tool: json.RawMessage(`{"lamp_eval_proactive":true}`)}}
	for i, x := range rows {
		x.ID, x.DotID, x.SessionID, x.Owner, x.Modality = newUUID(), room.DotID, room.ID, o, api.Text
		if _, err := db.AppendEvent(ctx, x, uint64(i)); err != nil {
			t.Fatal(err)
		}
	}
	s := service{repo: db, runs: db, workbenchHistory: db}
	c, err := s.harvestEvalSession(ctx, o, room.ID)
	if err != nil {
		t.Fatal(err)
	}
	var in agenteval.ReplayInput
	if err = json.Unmarshal(c.Input, &in); err != nil {
		t.Fatal(err)
	}
	if in.Prompt != "trigger" || strings.Contains(string(c.Input), "bystander") || !strings.Contains(string(c.Expected), "trigger result") {
		t.Fatal(string(c.Input), string(c.Expected))
	}
}

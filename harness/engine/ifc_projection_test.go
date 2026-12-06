package engine

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

// Check both ends against the active run's nonce before inspecting the
// unchanged JSON record that the model is asked to treat as data.
func unwrappedIFC(t *testing.T, ctx context.Context, m providers.Message, source string) string {
	t.Helper()
	state := ifc.Snapshot(ctx)
	if !state.IsTainted || len(state.BoundaryNonce) != 32 || m.TrustLevel != api.UntrustedExternal || m.UntrustedSource != source || len(m.Parts) == 0 {
		t.Fatalf("missing IFC projection for %s, level %s, source %s", source, m.TrustLevel, m.UntrustedSource)
	}
	tag := "lamp_untrusted_data_" + state.BoundaryNonce
	body, open := strings.CutPrefix(m.Parts[0].Text, "<"+tag+" source=\""+source+"\">\n")
	body, close := strings.CutSuffix(body, "\n</"+tag+">")
	if !open || !close || strings.Contains(body, state.BoundaryNonce) {
		t.Fatalf("invalid IFC boundary for %s", source)
	}
	return body
}

func projectionTracker(t *testing.T) context.Context {
	t.Helper()
	ctx, err := ifc.WithTracker(t.Context(), ifc.State{}, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	return ctx
}

func TestIFCReplayOnlyObservesRetainedSources(t *testing.T) {
	h, s := setup(t, Config{Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
		return providers.Loopback{}, nil
	}})
	const raw = `{"document":"stored source"}`
	intent, err := toolEvent(providers.Message{Role: api.Assistant, ToolCalls: []providers.ToolCall{call("a", "remote_notes", "{}")}})
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := toolResultEvent(providers.Message{Role: api.Tool, ToolCallID: "a", Parts: []providers.Part{{Text: raw}}}, activity{UntrustedSource: "remote_notes"})
	if err != nil {
		t.Fatal(err)
	}
	w := harness.Window{Events: []harness.SessionEvent{
		{Role: api.User, Text: "previous turn"}, intent, receipt,
		{Role: api.User, Text: "new turn"},
	}}
	before, _ := json.Marshal(w)
	var previous string
	for _, keep := range []int{2, 2, 1} {
		ctx := projectionTracker(t)
		history, err := h.history(ctx, s, w)
		if err != nil {
			t.Fatal(err)
		}
		p := DefaultPrimaryProfile()
		p.MaxRecentTurns = keep
		in, err := h.modelInput(ctx, s, history, newView(), p, nil)
		if err != nil {
			t.Fatal(err)
		}
		if keep == 1 {
			if ifc.Snapshot(ctx).IsTainted || len(in) != 2 || in[1].TrustLevel != api.TrustedOwner {
				t.Fatal("an excluded historical observation tainted a clean turn")
			}
			continue
		}
		result := in[len(in)-2]
		if result.ToolCallID != "a" || unwrappedIFC(t, ctx, result, "remote_notes") != raw || previous == result.Parts[0].Text {
			t.Fatal("tool identity, body or per-run boundary changed")
		}
		previous = result.Parts[0].Text
	}
	after, _ := json.Marshal(w)
	if string(before) != string(after) {
		t.Fatal("projection altered canonical receipt")
	}
}

func TestIFCOwnerInputsOnlyFromCurrentRun(t *testing.T) {
	owner := api.Scope{TenantID: "app.im", UserID: "owner"}
	actor := &api.Participant{ActorType: "HUMAN", ActorID: "owner", DisplayName: "Owner"}
	peer := &api.Participant{ActorType: "HUMAN", ActorID: "other", DisplayName: "Owner"}
	bot := &api.Participant{ActorType: "AGENT", ActorID: "owner", DisplayName: "Owner"}
	s := runStep{run: store.Run{Owner: owner, SessionID: "room", Origin: store.OriginUserTurn},
		session: harness.Session{Owner: owner, ID: "room", Topology: "GROUP", AppID: "im"},
		in:      RunInput{Participant: actor, Text: "current request"}, c: runCheckpoint{OriginSeq: 4}}
	event := func(seq uint64, p *api.Participant, text string) harness.SessionEvent {
		return harness.SessionEvent{Seq: seq, Owner: owner, SessionID: "room", Role: api.User, Subtype: "STEER", Participant: p, Text: text}
	}
	ctx := projectionTracker(t)
	if err := s.seedOwner(ctx); err != nil {
		t.Fatal(err)
	}
	events := []harness.SessionEvent{event(1, actor, "earlier request"), event(5, peer, "peer"), event(6, bot, "bot"), event(7, actor, "use example.org")}
	if err := s.seedSteers(ctx, events); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(ifc.OwnerPrompts(ctx), []string{"current request", "use example.org"}) || !slices.Contains(ifc.Snapshot(ctx).TrustedDomains, "example.org") {
		t.Fatal("owner-only seed lost current steering or admitted an unrelated author")
	}
	for _, in := range []RunInput{{Participant: peer, Text: "peer"}, {Participant: bot, Text: "bot"}, {Participant: actor, Text: "child", Delegated: true}} {
		s.in = in
		ctx = projectionTracker(t)
		if err := s.seedOwner(ctx); err != nil || len(ifc.OwnerPrompts(ctx)) != 0 {
			t.Fatal("non-owner prompt reached the verifier", err)
		}
	}
}

func TestIFCPrivateTriggerAndSummaryRemainData(t *testing.T) {
	h, s := setup(t, Config{Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
		return providers.Loopback{}, nil
	}})
	ctx := projectionTracker(t)
	step := runStep{session: s, run: store.Run{Origin: store.OriginProactiveEventBatch}, in: RunInput{Text: "check for updates", Events: json.RawMessage(`[{"value":"external update"}]`)}}
	w, err := step.pulseWindow(harness.Window{Summary: &harness.SessionEvent{Role: api.System, Modality: api.Summary, Text: "old observation", Tool: json.RawMessage(`{"lamp_untrusted_source":"historical_summary"}`)}})
	if err != nil {
		t.Fatal(err)
	}
	history, err := h.history(ctx, s, w)
	if err != nil {
		t.Fatal(err)
	}
	in, err := h.modelInput(ctx, s, history, newView(), DefaultPrimaryProfile(), nil)
	if err != nil || len(in) != 3 || in[1].Role != api.User || in[1].StartsUserTurn() || !in[1].CacheBreakpoint {
		t.Fatal("external summary lost its bounded data slot", err)
	}
	if unwrappedIFC(t, ctx, in[1], "historical_summary") != "old observation" || !strings.Contains(unwrappedIFC(t, ctx, in[2], "external_events"), "external update") {
		t.Fatal("missing summary or private events")
	}
	if err := step.seedOwner(ctx); err != nil || len(ifc.OwnerPrompts(ctx)) != 0 {
		t.Fatal("scheduled trigger became owner intent", err)
	}
}

type voiceProjectionTools struct {
	ifcDispatchTools
	prompts [][]string
}

func (v *voiceProjectionTools) Invoke(ctx context.Context, owner api.Scope, c providers.ToolCall) (json.RawMessage, error) {
	v.prompts = append(v.prompts, ifc.OwnerPrompts(ctx))
	return v.ifcDispatchTools.Invoke(ctx, owner, c)
}

func TestIFCRealtimeOutputsAndCurrentTranscript(t *testing.T) {
	up := &testStream{events: make(chan providers.RealtimeEvent, 8)}
	rp := &realtimeFixture{stream: up}
	registry := new(voiceProjectionTools)
	p := DefaultPrimaryProfile()
	p.ToolNames = []string{"web_fetch"}
	h, s := setup(t, Config{Primary: p, Tools: registry,
		Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
			return providers.Loopback{}, nil
		},
		Realtime: func(context.Context, providers.Role) (providers.RealtimeProvider, error) { return rp, nil }})
	for _, turn := range []string{"one", "two"} {
		up.events <- providers.RealtimeEvent{Kind: providers.SpeechStart, TurnID: turn}
		up.events <- providers.RealtimeEvent{Kind: providers.TranscriptFinal, Role: api.User, TurnID: turn, Text: "read https://reference.invalid/" + turn}
		c := call(turn, "web_fetch", `{"url":"https://reference.invalid/`+turn+`"}`)
		up.events <- providers.RealtimeEvent{Kind: providers.ToolCallReady, ToolCall: &c}
	}
	close(up.events)
	q := CallRequest{Owner: s.Owner, SessionID: s.ID, CallID: uuid(), Mode: providers.Voice}
	if err := (StreamDriver{h}).Run(t.Context(), q, &testStream{}); err != nil {
		t.Fatal(err)
	}
	if len(registry.prompts) != 2 || len(up.sent) != 2 {
		t.Fatalf("expected two tool requests and responses, got %d and %d", len(registry.prompts), len(up.sent))
	}
	var boundary string
	for i, turn := range []string{"one", "two"} {
		if !slices.Equal(registry.prompts[i], []string{"read https://reference.invalid/" + turn}) {
			t.Fatal("verifier context crossed realtime turn boundaries")
		}
		r := up.sent[i].ToolResult
		if r == nil || r.IsError || !r.ProjectedText || !json.Valid(r.Output) || r.CallID != turn {
			t.Fatal("missing realtime receipt projection")
		}
		line, _, _ := strings.Cut(r.ModelOutput(), "\n")
		if !strings.HasPrefix(line, "<lamp_untrusted_data_") || !strings.Contains(r.ModelOutput(), "external-only-text") || (boundary != "" && boundary != line) {
			t.Fatal("expected literal stable per-call boundaries on the realtime model wire")
		}
		boundary = line
	}
}

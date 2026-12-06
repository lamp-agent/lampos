package openai_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/providers/openai"
)

func TestRealtimeEditsPreserveSeedAndLiveOutputPositions(t *testing.T) {
	type event struct {
		Type     string
		ItemID   string `json:"item_id"`
		Previous string `json:"previous_item_id"`
		Item     struct {
			ID, Type, Output string
			CallID           string `json:"call_id"`
		}
	}
	var wire []event
	const completed = `{"id":"response1","status":"completed","output":[{"id":"live-intent","type":"function_call","call_id":"A","name":"live","arguments":"{}"}]}`
	closed := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(closed)
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		for {
			var msg event
			if err := wsjson.Read(r.Context(), conn, &msg); err != nil {
				return
			}
			wire = append(wire, msg)
			switch msg.Type {
			case "session.update":
				err = wsjson.Write(r.Context(), conn, map[string]string{"type": "session.updated"})
			case "conversation.item.create":
				if msg.Item.Output == "seed B" {
					// As in a real call, Receive publishes only completed tool requests.
					err = conn.Write(r.Context(), websocket.MessageText, []byte(`{"type":"response.done","response":`+completed+`}`))
				}
				if msg.Item.Output == "masked live A" {
					// Report a replacement rejected by the provider.
					err = conn.Write(r.Context(), websocket.MessageText, []byte(`{"type":"error","error":{"code":"invalid_item"}}`))
				}
			case "response.create":
				// Redeliver the terminal frame after the tool result has already
				// triggered the next model response. The next observable event must
				// be the user's speech, with no second tool request or model response.
				err = conn.Write(r.Context(), websocket.MessageText, []byte(`{"type":"response.done","event_id":"redelivery","response":`+completed+`}`))
				if err == nil {
					err = wsjson.Write(r.Context(), conn, map[string]string{"type": "input_audio_buffer.speech_started", "item_id": "user2"})
				}
			case "response.cancel":
				return
			}
			if err != nil {
				return
			}
		}
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	p, err := openai.NewRealtime(providers.Endpoint{Protocol: "openai-realtime", BaseURL: "ws" + strings.TrimPrefix(server.URL, "http"), Model: "rt", Timeout: 5 * time.Second, MaxConcurrency: 1}, server.Client(), nil)
	if err != nil {
		t.Fatal(err)
	}
	s, err := p.Open(ctx, providers.RealtimeOptions{Mode: providers.Voice, Context: []providers.Message{
		{Role: api.Assistant, ToolCalls: []providers.ToolCall{{ID: "A", Name: "a", Arguments: "{}"}, {ID: "B", Name: "b", Arguments: "{}"}}},
		{Role: api.Tool, ToolCallID: "A", Parts: []providers.Part{{Text: "seed A"}}},
		{Role: api.Tool, ToolCallID: "B", Parts: []providers.Part{{Text: "seed B"}}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	e, err := s.Receive(ctx)
	if err != nil || e.Kind != providers.ToolCallReady {
		t.Fatalf("live tool request: %v, %v", e, err)
	}
	if err := s.Send(ctx, providers.RealtimeEvent{Kind: providers.ToolResultSubmit, ToolResult: &providers.ToolResult{CallID: "A", Output: []byte(`"live A"`)}}); err != nil {
		t.Fatal(err)
	}
	if e, err = s.Receive(ctx); err != nil || e.Kind != providers.SpeechStart || e.TurnID != "user2" {
		t.Fatalf("completed tool batch redelivery: got %+v, %v", e, err)
	}
	editor := s.(providers.RealtimeHistoryEditor)
	edits := []providers.ToolOutputEdit{
		{SeedIndex: 2, CallID: "A", Text: "masked seed A"},
		{SeedIndex: 3, CallID: "B", Text: "masked seed B"},
		{CallID: "A", Text: "masked live A"},
	}
	if err := editor.ReplaceToolOutputs(ctx, []providers.ToolOutputEdit{edits[0], {CallID: "missing"}}); err == nil {
		t.Fatal("accepted unavailable tool output")
	}
	if err := editor.ReplaceToolOutputs(ctx, edits); err != nil {
		t.Fatal(err)
	}
	if err := s.Send(ctx, providers.RealtimeEvent{Kind: providers.Interrupt}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Receive(ctx); err == nil || !strings.Contains(err.Error(), "invalid_item") {
		t.Fatalf("expected provider error, got %v", err)
	}
	<-closed
	// setup, four seed items, live output, response.create, three edit pairs, interrupt
	if len(wire) != 14 || wire[6].Type != "response.create" || wire[13].Type != "response.cancel" {
		t.Fatalf("unexpected wire events: %+v", wire)
	}
	for i, original := range []int{3, 4, 5} {
		del, add := wire[7+i*2], wire[8+i*2]
		previous := []string{wire[2].Item.ID, wire[8].Item.ID, "live-intent"}[i]
		if del.Type != "conversation.item.delete" || del.ItemID != wire[original].Item.ID ||
			add.Type != "conversation.item.create" || add.Item.Type != "function_call_output" ||
			add.Previous != previous || add.Item.CallID != edits[i].CallID || add.Item.Output != edits[i].Text ||
			add.Item.ID == "" || add.Item.ID == del.ItemID {
			t.Fatalf("edit %d: delete %+v, add %+v, want predecessor %s", i, del, add, previous)
		}
	}
}

package engine

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers"
)

func TestRealtimeDelegationUsesTheCurrentTurn(t *testing.T) {
	for _, tc := range []struct {
		name string
		sync bool
	}{{"private speech", false}, {"delayed transcription", true}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			up := &testStream{events: make(chan providers.RealtimeEvent, 6)}
			h, primary := setup(t, Config{
				Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
					return providers.Loopback{}, nil
				},
				Realtime: func(context.Context, providers.Role) (providers.RealtimeProvider, error) {
					return &realtimeFixture{stream: up}, nil
				},
			})
			old := providers.RealtimeEvent{Kind: providers.TranscriptFinal, TurnID: "old", Role: api.User, Text: "previous request"}
			current := providers.RealtimeEvent{Kind: providers.TranscriptFinal, TurnID: "new", Role: api.User, Text: "new request"}
			before := call("before-final", "spawn_subagent", `{"task":"first","mode":"queued"}`)
			after := call("after-final", "spawn_subagent", `{"task":"second","mode":"queued"}`)
			up.events <- old
			up.events <- providers.RealtimeEvent{Kind: providers.SpeechStart, TurnID: "new"}
			up.events <- old // The prior final may be repeated after the new speaker activity.
			up.events <- providers.RealtimeEvent{Kind: providers.ToolCallReady, ToolCall: &before}
			up.events <- current
			up.events <- providers.RealtimeEvent{Kind: providers.ToolCallReady, ToolCall: &after}
			close(up.events)

			req := CallRequest{CallID: uuid(), SessionID: primary.ID, Owner: primary.Owner, Mode: providers.Voice, SyncCallContext: tc.sync}
			if err := (StreamDriver{h}).Run(ctx, req, &testStream{}); err != nil {
				t.Fatal(err)
			}
			if len(up.sent) != 2 {
				t.Fatalf("got %d tool replies, want two", len(up.sent))
			}
			want := []string{
				durableCallEventID(primary.ID, req.CallID, before.ID, api.System),
				durableCallEventID(primary.ID, req.CallID, after.ID, api.System),
			}
			if tc.sync {
				want[1] = durableCallEventID(primary.ID, req.CallID, current.TurnID, api.User)
			}
			for i, e := range up.sent {
				var accepted struct {
					SessionID string `json:"session_id"`
				}
				if e.ToolResult == nil || e.ToolResult.IsError {
					t.Fatalf("delegation %d failed: %+v", i, e.ToolResult)
				}
				if err := json.Unmarshal(e.ToolResult.Output, &accepted); err != nil {
					t.Fatal(err)
				}
				child, err := h.cfg.Store.Get(ctx, primary.Owner, accepted.SessionID)
				if err != nil {
					t.Fatal(err)
				}
				if child.SpawnedFromEventID != want[i] {
					t.Errorf("delegation %d source = %s, want %s", i, child.SpawnedFromEventID, want[i])
				}
			}
		})
	}
}

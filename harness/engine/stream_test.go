package engine

import (
	"context"
	"encoding/json"
	"io"
	"sync"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/providers"
)

type testStream struct {
	events chan providers.RealtimeEvent
	mu sync.Mutex
	sent []providers.RealtimeEvent
}
func (s *testStream) Send(_ context.Context, e providers.RealtimeEvent) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sent = append(s.sent, e)
	return nil
}

func (s *testStream) Receive(ctx context.Context) (providers.RealtimeEvent, error) {
	select {
	case <-ctx.Done():
		return providers.RealtimeEvent{}, ctx.Err()
	case e, ok:=<-s.events:
		if !ok {
			return e, io.EOF
		}
		return e, nil
	}
}

func (*testStream) Close() error {
	return nil
}
type realtimeFixture struct {
	stream providers.RealtimeSession
	options providers.RealtimeOptions
}
func (f *realtimeFixture) Open(_ context.Context, opt providers.RealtimeOptions) (providers.RealtimeSession, error) {
	f.options = opt
	return f.stream, nil
}

func TestVoiceAndVideoShareContextAndDispatch(t *testing.T) {
	for _, tc := range []struct {
		name string
		mode providers.CallMode
		sync bool
	}{{"private voice", providers.Voice, false}, {"shared video", providers.Video, true}} {
		t.Run(tc.name, func(t *testing.T) {
			up := &testStream{events: make(chan providers.RealtimeEvent, 4)}
			rp := &realtimeFixture{stream: up}
			h, s := setup(t, Config{Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
					return providers.Loopback{}, nil
				}, Realtime: func(context.Context, providers.Role) (providers.RealtimeProvider, error) {
					return rp, nil
				}})
			ctx := context.Background()
			if _, err := h.append(ctx, &s, harness.SessionEvent{Role: api.User, Modality: api.Text, Text: "chat history"}); err != nil {
				t.Fatal(err)
			}
			transcript := providers.RealtimeEvent{Kind: providers.TranscriptFinal, Role: api.User, TurnID: "1", Text: "private call content"}
			up.events<-transcript
			up.events<-transcript
			c := call("spawn", "spawn_subagent", `{"task":"check once"}`)
			up.events<-providers.RealtimeEvent{Kind: providers.ToolCallReady, ToolCall: &c}
			close(up.events)
			req := CallRequest{Owner: s.Owner, SessionID: s.ID, CallID: uuid(), Mode: tc.mode, SyncCallContext: tc.sync}
			if err := (StreamDriver{h}).Run(ctx, req, &testStream{}); err != nil {
				t.Fatal(err)
			}
			if (len(rp.options.Context) > 0) != tc.sync || rp.options.Mode != tc.mode {
				t.Fatal(rp.options)
			}
			if len(up.sent) != 1 || up.sent[0].ToolResult == nil || up.sent[0].ToolResult.IsError {
				t.Fatal(up.sent)
			}
			var dispatch struct {
				SessionID string `json:"session_id"`
			}
			if err := json.Unmarshal(up.sent[0].ToolResult.Output, &dispatch); err != nil {
				t.Fatal(err)
			}
			child, err := h.cfg.Store.Get(ctx, s.Owner, dispatch.SessionID)
			if err != nil {
				t.Fatal(err)
			}
			window, err := h.cfg.Store.Recall(ctx, s.Owner, s.ID)
			if err != nil {
				t.Fatal(err)
			}
			if len(window.Events) != 2 || window.Events[1].ID != child.SpawnedFromEventID || child.ParentSessionID != s.ID {
				t.Fatal(window, child)
			}
			e := window.Events[1]
			if tc.sync && (e.Modality != api.VideoCall || e.Text != transcript.Text) {
				t.Fatal(e)
			}
			if !tc.sync && (e.Modality != api.SystemEvent || e.Text == transcript.Text) {
				t.Fatal("transcript leaked", e)
			}
		})
	}
}

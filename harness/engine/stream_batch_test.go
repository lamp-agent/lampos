package engine

import (
	"context"
	"testing"

	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/providers"
)

func TestRealtimeBatchDefersActionsUntilGuidanceIsUsed(t *testing.T) {
	up := &testStream{events: make(chan providers.RealtimeEvent, 4)}
	rp := &realtimeFixture{stream: up}
	f := &fixtures{}
	p := DefaultPrimaryProfile()
	p.ToolNames = []string{"load_skills", "inspect"}
	p.SkillNames = []string{"calendar"}
	compactions := 0
	h, s := setup(t, Config{
		Primary: p, Tools: f, Skills: skillFixture{f},
		Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
			return providers.Loopback{}, nil
		},
		Realtime: func(context.Context, providers.Role) (providers.RealtimeProvider, error) {
			return rp, nil
		},
		Compact: func(context.Context, harness.Session, HarnessProfile) error {
			compactions++
			return nil
		},
	})
	up.events<-providers.RealtimeEvent{Kind: providers.TranscriptFinal, Role: "user", TurnID: "a", Text: "do this"}
	b := providers.RealtimeEvent{Kind: providers.ToolBatchReady, ToolCalls: []providers.ToolCall{
			call("first", "inspect", "{}"), call("guide", "load_skills", "{}"),
		}}
	up.events<-b
	up.events<-b
	c := call("retry", "inspect", "{}")
	up.events<-providers.RealtimeEvent{Kind: providers.ToolCallReady, ToolCall: &c}
	close(up.events)
	err := (StreamDriver{h}).Run(context.Background(), CallRequest{CallID: uuid(), SessionID: s.ID, Owner: s.Owner, Mode: providers.Voice, SyncCallContext: true}, &testStream{})
	if err != nil {
		t.Fatal(err)
	}
	if compactions != 1 || f.ops.Load() != 1 || f.loads.Load() != 1 || len(up.sent) != 5 {
		t.Fatal(compactions, f.ops.Load(), f.loads.Load(), up.sent)
	}
	for i, id := range []string{"first", "guide", "first", "guide", "retry"} {
		r := up.sent[i].ToolResult
		if r == nil || r.CallID != id || r.IsError {
			t.Fatal(up.sent[i])
		}
		if id == "first" && string(r.Output) != deferredForGuidance {
			t.Fatal(r)
		}
	}
}

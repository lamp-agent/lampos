package engine

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/lamp-agent/lampos/providers"
)

func TestRealtimeMountsDiscoveredSchemaBeforeNextResponse(t *testing.T) {
	up := &testStream{events: make(chan providers.RealtimeEvent, 2)}
	rp := &realtimeFixture{stream: up}
	var names []string
	for i:=range 13 {
		names = append(names, fmt.Sprintf("op_%d", i))
	}
	profile := DefaultPrimaryProfile()
	profile.ToolNames = append(slices.Clone(names), "search_tools")
	h, s := setup(t, Config{Primary: profile, Tools: catalogFixture{names}, Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
			return providers.Loopback{}, nil
		}, Realtime: func(context.Context, providers.Role) (providers.RealtimeProvider, error) {
			return rp, nil
		}})
	search := call("discovery", "search_tools", `{"query":"op_8"}`)
	lookup := call("lookup", "op_8", "{}")
	up.events<-providers.RealtimeEvent{Kind: providers.ToolCallReady, ToolCall: &search}
	up.events<-providers.RealtimeEvent{Kind: providers.ToolCallReady, ToolCall: &lookup}
	close(up.events)
	err := (StreamDriver{h}).Run(context.Background(), CallRequest{Owner: s.Owner, SessionID: s.ID, CallID: uuid(), Mode: providers.Voice}, &testStream{})
	if err != nil {
		t.Fatal(err)
	}
	if len(up.sent) != 3 || up.sent[0].Kind != providers.UpdateTools || !slices.ContainsFunc(up.sent[0].Tools, func(d providers.ToolDefinition)bool {
		return d.Name == "op_8"
	}) || up.sent[1].ToolResult.CallID != "discovery" || up.sent[2].ToolResult.IsError {
		t.Fatal(up.sent)
	}
}

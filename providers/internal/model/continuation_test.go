package model

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
)

func TestReplayTrackingIsAttemptLocalAndPrivate(t *testing.T) {
	base := ChatRequest{Model: "fixture"}
	first := TrackReplay(base, true)
	next := TrackReplay(first, true)
	RecordReplay(first)
	RecordReplay(first)
	RecordReplay(next)
	if ReplayedBatches(base) != 0 || ReplayedBatches(first) != 2 || ReplayedBatches(next) != 1 {
		t.Fatal("replay metadata crossed attempts")
	}
	before, err := json.Marshal(base)
	if err != nil {
		t.Fatal(err)
	}
	after, err := json.Marshal(first)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatal("private replay counter changed JSON")
	}
}

func TestContinuationPrivateBoundAndBounded(t *testing.T) {
	e := Endpoint{Protocol: "gemini", BaseURL: "https://fixture.invalid", APIKeyEnv: "MODEL_KEY", Model: "fixture"}
	q := ChatRequest{}
	const fixture = "fixture-value-with-private-signature"
	var reads int
	pinned, err := e.BindTurn(t.Context(), &q, func(string) string { reads++; return "fixture-credential" })
	if err != nil || reads != 1 || pinned("MODEL_KEY") != "fixture-credential" || pinned("different") != "" || reads != 1 {
		t.Fatal("credential not pinned")
	}
	calls := []ToolCall{{ID: "one", Name: "alpha", Arguments: `{"id":1}`}, {ID: "two", Name: "beta", Arguments: "{}"}}
	c := q.CaptureContinuation("note", calls, fixture)
	if c == nil {
		t.Fatal("no receipt")
	}
	m := Message{Role: api.Assistant, Parts: []Part{{Text: "no"}, {Text: "te"}}, ToolCalls: calls, Continuation: c}
	for _, v := range []any{m, ChatDelta{Continuation: c}, ChatResult{Message: m}, c, *c} {
		raw, err := json.Marshal(v)
		if err != nil || bytes.Contains(raw, []byte("Continuation")) || strings.Contains(string(raw)+fmt.Sprintf("%+v %#v", v, v), fixture) {
			t.Fatal("continuation leaked through public serialization or formatting")
		}
	}
	raw, err := c.MarshalBinary()
	if err != nil || c.Size() != len(raw) || (*Continuation)(nil).Size() != 0 || bytes.Contains(raw, []byte("fixture-credential")) || bytes.Contains(raw, []byte("alpha")) || bytes.Contains(raw, []byte("note")) {
		t.Fatal("invalid private receipt")
	}
	m.Continuation, err = ParseContinuation(raw)
	if err != nil {
		t.Fatal(err)
	}
	raw[2] ^= 1
	var decoded string
	if text, ok := q.RestoreContinuation(m, &decoded); !ok || text != "note" || decoded != fixture {
		t.Fatal("receipt did not survive independent roundtrip")
	}
	invalid, err := ParseContinuation(raw)
	if err != nil {
		t.Fatal(err)
	}
	copied := m
	copied.Continuation = invalid
	if _, ok := q.RestoreContinuation(copied, &decoded); ok {
		t.Error("altered tag restored")
	}
	copied = m
	copied.ToolCalls = []ToolCall{calls[1], calls[0]}
	if _, ok := q.RestoreContinuation(copied, &decoded); ok {
		t.Error("batch order mismatch restored")
	}
	copied = m
	copied.Parts = []Part{{Text: "changed"}}
	if _, ok := q.RestoreContinuation(copied, &decoded); ok {
		t.Error("altered text restored")
	}
	for _, change := range []string{"model", "endpoint", "credential", "protocol", "display"} {
		other := e
		key := "fixture-credential"
		var next ChatRequest
		switch change {
		case "model":
			next.Model = "new"
		case "endpoint":
			other.BaseURL += "/other-project"
		case "protocol":
			other.Protocol = "openai-responses"
		case "credential":
			key = "new"
		case "display":
			other.ExposeReasoningSummary = true
		}
		if _, err := other.BindTurn(t.Context(), &next, func(string) string { return key }); err != nil {
			t.Fatal(err)
		}
		if _, ok := next.RestoreContinuation(m, &decoded); ok {
			t.Errorf("restored after change of %s", change)
		}
	}
	if q.CaptureContinuation("", calls, strings.Repeat("x", MaxContinuationBytes)) != nil || q.CaptureContinuation("", nil, fixture) != nil {
		t.Fatal("empty or oversized receipt retained")
	}
	raw[0]++
	for _, bad := range [][]byte{nil, raw[:32], raw, make([]byte, MaxContinuationBytes+1)} {
		if _, err := ParseContinuation(bad); err == nil {
			t.Fatal("invalid wire receipt accepted")
		}
	}
}

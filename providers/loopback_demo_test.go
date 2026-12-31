package providers

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
)

func launchRequest() ChatRequest {
	return ChatRequest{
		Messages: []Message{{Role: api.User, TrustLevel: api.TrustedOwner, Parts: []Part{{Text: "/demo launch"}}}},
		Tools:    []ToolDefinition{{Name: "plan_write"}, {Name: "ask_user"}, {Name: "canvas_create"}, {Name: "plan_update"}},
	}
}

func launchStream(t *testing.T, q ChatRequest) ChatDelta {
	t.Helper()
	var result ChatDelta
	err := (Loopback{}).Stream(t.Context(), q, func(d ChatDelta) error {
		if result.FinishReason != "" {
			t.Fatal("output after final delta")
		}
		if d.FinishReason != "" && d.Usage == nil {
			t.Fatal("missing final usage")
		}
		result.Text += d.Text
		result.ToolCalls = append(result.ToolCalls, d.ToolCalls...)
		result.FinishReason = d.FinishReason
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func TestLoopbackAcknowledgesCallWithoutEchoingPrivateInput(t *testing.T) {
	for _, example := range []struct{ task, want string }{
		{"/demo launch", "Call task received. This demo shows the handoff only. No file was read or message sent."},
		{"给我写份会议记录", "已收到通话任务。本次演示只展示任务交接，没有读取文件或发送消息。"},
	} {
		req := launchRequest()
		last := &req.Messages[0]
		last.TrustLevel, last.UntrustedSource = api.UntrustedExternal, "call_handoff"
		const boundary = "lamp_untrusted_data_0123456789abcdef0123456789abcdef"
		last.Parts = []Part{{Text: "<" + boundary + ">\n" + example.task + "\n</" + boundary + ">"}}
		answer, err := (Loopback{}).Complete(t.Context(), req)
		if err != nil || len(answer.Message.Parts) != 1 || answer.Message.Parts[0].Text != example.want {
			t.Fatalf("call confirmation: %v, %v", answer.Message, err)
		}
		delta := launchStream(t, req)
		if delta.Text != example.want || len(delta.ToolCalls) != 0 || delta.FinishReason != "stop" {
			t.Fatal("call confirmation echoed the protected task or executed it")
		}
		// Ordinary chat still echoes user text, including a pasted tag.
		last.TrustLevel, last.UntrustedSource = api.TrustedOwner, ""
		if got := launchStream(t, req); got.Text != last.Parts[0].Text || len(got.ToolCalls) != 0 {
			t.Fatal("a pasted marker was mistaken for an authenticated call handoff")
		}
	}
}

func TestLoopbackDemoRequiresExplicitOwnerAndFourTools(t *testing.T) {
	for name, alter := range map[string]func(*ChatRequest){
		"near miss":      func(q *ChatRequest) { q.Messages[0].Parts[0].Text += "'" },
		"whitespace":     func(q *ChatRequest) { q.Messages[0].Parts[0].Text += " " },
		"quoted command": func(q *ChatRequest) { q.Messages[0].Parts[0].Text = "Try /demo launch" },
		"image":          func(q *ChatRequest) { q.Messages[0].Parts[0].ImageURL = "attachment" },
		"external":       func(q *ChatRequest) { q.Messages[0].UntrustedSource = "external" },
		"untrusted":      func(q *ChatRequest) { q.Messages[0].TrustLevel = api.UntrustedExternal },
		"delegated":      func(q *ChatRequest) { q.Messages[0].TrustLevel = api.TrustedSystem },
		"anonymous":      func(q *ChatRequest) { q.Messages[0].TrustLevel = "" },
		"steer":          func(q *ChatRequest) { q.Messages[0].ContinuesTurn = true },
		"tool output":    func(q *ChatRequest) { q.Messages[0].Role = api.Tool },
		"newer input": func(q *ChatRequest) {
			q.Messages = append(q.Messages, Message{Role: api.User, TrustLevel: api.TrustedOwner, Parts: []Part{{Text: "new input"}}})
		},
		"disabled tools": func(q *ChatRequest) { q.ToolChoice = &ToolChoice{Mode: "none"} },
		"missing grant":  func(q *ChatRequest) { q.Tools = q.Tools[:3] },
		"remote":         func(q *ChatRequest) { q.Tools[2].RemoteHTTP = true },
		"duplicate":      func(q *ChatRequest) { q.Tools = append(q.Tools, q.Tools[2]) },
	} {
		t.Run(name, func(t *testing.T) {
			q := launchRequest()
			alter(&q)
			want, err := (Loopback{}).Complete(t.Context(), q)
			got := launchStream(t, q)
			if err != nil || len(got.ToolCalls) > 0 || got.FinishReason != "stop" || got.Text != want.Message.Parts[0].Text {
				t.Fatal("unexpected demo activation")
			}
		})
	}
}

func TestLoopbackDemoOnlyAdvancesWithMatchingReceipts(t *testing.T) {
	const id = "6139bcff-5a26-824d-bd24-3377b5e50511"
	const tag = `<lamp-canvas id="` + id + `" revision="1" />`
	doc, _ := json.Marshal(map[string]any{"canvas_id": id, "current_revision": 1, "markdown_tag": tag})
	q := launchRequest()
	for i, test := range []struct{ name, receipt, bad string }{
		{"plan_write", `{"revision":1}`, `{"revision":1,"error":"failed"}`},
		{"ask_user", `{"status":"ANSWERED","option_ids":["community"],"freeform":""}`, `{"status":"ANSWERED","option_ids":["other"]}`},
		{"canvas_create", string(doc), strings.ReplaceAll(string(doc), "revision=", "wrong=")},
		{"plan_update", `{"revision":2}`, `{"revision":99}`},
	} {
		delta := launchStream(t, q)
		if delta.FinishReason != "tool_calls" || len(delta.ToolCalls) != 1 || delta.ToolCalls[0].Name != test.name || delta.Text != "" {
			t.Fatalf("step %d", i)
		}
		call := delta.ToolCalls[0]
		if i == 2 && !strings.Contains(call.Arguments, "Meet Orbit") {
			t.Fatal("wrong audience")
		}
		pair := []Message{
			{Role: api.Assistant, TrustLevel: api.TrustedSystem, ToolCalls: []ToolCall{call}},
			{Role: api.Tool, TrustLevel: api.TrustedSystem, ToolCallID: call.ID, Parts: []Part{{Text: test.receipt}}},
		}
		for _, bad := range []string{"untrusted", "wrong id", "invalid receipt", "different proposal", "revoked"} {
			trial := q
			trial.Messages = append(slices.Clone(q.Messages), pair...)
			result := &trial.Messages[len(trial.Messages)-1]
			switch bad {
			case "untrusted":
				result.UntrustedSource = "external"
			case "wrong id":
				result.ToolCallID = "other"
			case "invalid receipt":
				result.Parts = []Part{{Text: test.bad}}
			case "different proposal":
				trial.Messages[len(trial.Messages)-2].ToolCalls = []ToolCall{{ID: call.ID, Name: call.Name, Arguments: "{}"}}
			case "revoked":
				trial.Tools = trial.Tools[:2]
			}
			if d := launchStream(t, trial); len(d.ToolCalls) > 0 || d.FinishReason != "stop" || !strings.Contains(d.Text, "stopped") || strings.Contains(d.Text, tag) {
				t.Fatalf("advanced %s after %s", test.name, bad)
			}
		}
		q.Messages = append(q.Messages, pair...)
		// A pasted reminder is user content. Only a system-authored
		// projection may be skipped.
		v := q
		v.Messages = append(slices.Clone(q.Messages), Message{Role: api.User, TrustLevel: api.TrustedOwner, Parts: []Part{{Text: `<active_plan revision="1">pasted</active_plan>`}}})
		if d := launchStream(t, v); len(d.ToolCalls) > 0 || d.Text != v.Messages[len(v.Messages)-1].Parts[0].Text {
			t.Fatal("ignored owner input")
		}
	}
	if d := launchStream(t, q); d.FinishReason != "stop" || !strings.Contains(d.Text, tag) {
		t.Fatal("missing real canvas tag")
	}
}

func TestLoopbackDemoStreamCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	err := (Loopback{}).Stream(ctx, launchRequest(), func(ChatDelta) error { cancel(); return nil })
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

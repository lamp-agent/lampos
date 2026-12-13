package openai

import (
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers/internal/model"
)

func TestReasoningEffortIsAnEndpointSetting(t *testing.T) {
	ep := model.Endpoint{Model: "fixture", Timeout: time.Second, MaxConcurrency: 1, BaseURL: "https://fixture.invalid/v1"}
	req := model.ChatRequest{Messages: []model.Message{{Role: api.User, Parts: []model.Part{{Text: "test"}}}}}
	for _, protocol := range []string{"ollama", "openai-chat", "openai-responses"} {
		ep.Protocol = protocol
		for _, effort := range []string{"", "none", "minimal", "low", "medium", "high", "xhigh"} {
			ep.ReasoningEffort = effort
			for _, stream := range []bool{false, true} {
				for _, expose := range []bool{false, true} {
					ep.ExposeReasoningSummary = expose
					if protocol != "openai-responses" {
						c, err := New(ep, nil, nil)
						if err != nil {
							t.Fatal(err)
						}
						body, err := c.chatBody(req, stream)
						if err != nil {
							t.Fatal(err)
						}
						got, specified := body["reasoning_effort"]
						if specified != (effort != "") || specified && got != effort || body["reasoning"] != nil {
							t.Fatalf("bad chat option for %s %q", protocol, effort)
						}
						continue
					}
					c, err := NewResponses(ep, nil, nil)
					if err != nil {
						t.Fatal(err)
					}
					body, err := c.body(req, stream)
					if err != nil {
						t.Fatal(err)
					}
					opts, specified := body["reasoning"].(map[string]string)
					_, hasEffort := opts["effort"]
					_, hasSummary := opts["summary"]
					if specified != (effort != "" || expose) || hasEffort != (effort != "") || opts["effort"] != effort ||
						hasSummary != expose || expose && opts["summary"] != "auto" || body["reasoning_effort"] != nil || body["store"] != false {
						t.Fatalf("bad responses options for %q, summary=%v: %v", effort, expose, opts)
					}
				}
			}
		}
	}
	ep.ExposeReasoningSummary = false
	for _, effort := range []string{"None", "high ", "arbitrary", "1", "low\n"} {
		ep.ReasoningEffort = effort
		if ep.Validate() == nil {
			t.Errorf("unexpected effort accepted %q", effort)
		}
	}
	ep.ReasoningEffort = "low"
	for _, p := range []string{"anthropic", "gemini", "openai-embeddings", "loopback"} {
		ep.Protocol = p
		if ep.Validate() == nil {
			t.Errorf("%s silently ignored effort", p)
		}
	}
}

func TestResponsesContinuationRequiresSameReasoningEffort(t *testing.T) {
	ep := model.Endpoint{Protocol: "openai-responses", BaseURL: "https://fixture.invalid/v1", Model: "fixture"}
	bound := func(effort string) model.ChatRequest {
		ep.ReasoningEffort = effort
		q := model.ChatRequest{}
		if _, err := ep.BindTurn(t.Context(), &q, nil); err != nil {
			t.Fatal(err)
		}
		return q
	}
	calls := []model.ToolCall{{ID: "a", Name: "lookup", Arguments: "{}"}}
	for _, effort := range []string{"", "low", "high"} {
		m := model.Message{Role: api.Assistant, ToolCalls: calls, Continuation: bound(effort).CaptureContinuation("", calls, "opaque")}
		for _, next := range []string{"", "low", "high"} {
			var payload string
			if _, ok := bound(next).RestoreContinuation(m, &payload); ok != (effort == next) || ok && payload != "opaque" {
				t.Fatalf("continuation mismatch %q -> %q", effort, next)
			}
		}
	}
}

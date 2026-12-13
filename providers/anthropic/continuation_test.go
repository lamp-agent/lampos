package anthropic

import (
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers/internal/model"
)

func TestInterleavedThinkingReplaysOnlySignedToolBatch(t *testing.T) {
	for _, stream := range []bool{false, true} {
		for _, adaptive := range []bool{false, true} {
			t.Run(fmt.Sprintf("stream=%t/adaptive=%t", stream, adaptive), func(t *testing.T) {
				var summary string
				if adaptive {
					summary = "Public summary."
				}
				items := []string{
					fmt.Sprintf(`{"type":"thinking","thinking":%q,"signature":"private-sig"}`, summary),
					`{"type":"redacted_thinking","data":"private-data"}`,
					`{"type":"text","text":"A"}`,
					`{"type":"tool_use","id":"tool1","name":"lookup","input":{}}`,
					`{"type":"text","text":"B"}`,
					`{"type":"tool_use","id":"tool2","name":"lookup","input":{}}`,
				}
				inputs := make(chan requestBody, 3)
				p := mockClient(t, func(w http.ResponseWriter, r *http.Request) {
					var input requestBody
					if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
						t.Error(err)
						return
					}
					inputs <- input
					beta := r.Header.Get("anthropic-beta") == "interleaved-thinking-2025-05-14"
					if beta != (input.Thinking != nil && !adaptive) {
						t.Error("wrong interleaving header")
					}
					if !input.Stream {
						fmt.Fprintf(w, `{"type":"message","role":"assistant","stop_reason":"tool_use","content":[%s]}`, strings.Join(items, ","))
						return
					}
					w.Header().Set("Content-Type", "text/event-stream")
					event(w, "message_start", `{"type":"message_start","message":{"content":[]}}`)
					for i, raw := range items {
						if i == 0 {
							raw = `{"type":"thinking","thinking":""}`
						}
						event(w, "content_block_start", fmt.Sprintf(`{"type":"content_block_start","index":%d,"content_block":%s}`, i, raw))
						if i == 0 {
							event(w, "content_block_delta", fmt.Sprintf(`{"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":%q}}`, summary))
							for _, s := range []string{"private-", "sig"} {
								event(w, "content_block_delta", fmt.Sprintf(`{"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":%q}}`, s))
							}
						}
						event(w, "content_block_stop", fmt.Sprintf(`{"type":"content_block_stop","index":%d}`, i))
					}
					event(w, "message_delta", `{"type":"message_delta","delta":{"stop_reason":"tool_use"}}`)
					event(w, "message_stop", `{"type":"message_stop"}`)
				}, func(e *model.Endpoint) {
					if adaptive {
						e.AdaptiveThinking = true
						e.ExposeReasoningSummary = true
					} else {
						e.ThinkingBudgetTokens = 2048
					}
				})
				q := simpleRequest()
				q.Tools = []model.ToolDefinition{{Name: "lookup", Parameters: json.RawMessage(`{"type":"object"}`)}}
				var msg model.Message
				if stream {
					msg.Role = api.Assistant
					var text, public string
					err := p.Stream(t.Context(), q, func(d model.ChatDelta) error {
						text += d.Text
						public += d.PublicSummary
						if d.Continuation != nil && len(d.ToolCalls) == 0 {
							t.Error("premature continuation")
						}
						if d.FinishReason != "" {
							msg.ToolCalls = d.ToolCalls
							msg.Continuation = d.Continuation
						}
						return nil
					})
					if err != nil || public != summary || text != "AB" {
						t.Fatalf("stream presentation mismatch: %v", err)
					}
					msg.Parts = []model.Part{{Text: text}}
				} else {
					got, err := p.Complete(t.Context(), q)
					if err != nil {
						t.Fatal(err)
					}
					msg = got.Message
				}
				<-inputs
				if msg.Continuation == nil {
					t.Fatal("missing signed receipt")
				}
				q.Messages = append(q.Messages, msg,
					model.Message{Role: api.Tool, ToolCallID: "tool1", Parts: []model.Part{{Text: "one"}}},
					model.Message{Role: api.Tool, ToolCallID: "tool2", Parts: []model.Part{{Text: "two"}}})
				tracked := model.TrackReplay(q, true)
				if _, err := p.Complete(t.Context(), tracked); err != nil {
					t.Fatal(err)
				}
				continued := <-inputs
				if continued.Thinking == nil || (continued.Thinking.Type == "adaptive") != adaptive || len(continued.Messages) != 3 {
					t.Fatal("thinking disabled on native continuation")
				}
				var want []block
				if err := json.Unmarshal([]byte("["+strings.Join(items, ",")+"]"), &want); err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(continued.Messages[1].Content, want) || model.ReplayedBatches(tracked) != 1 {
					t.Fatal("signed blocks or relative positions changed")
				}
				q.Messages[1].ToolCalls[0].Arguments = `{"edited":true}`
				tracked = model.TrackReplay(q, true)
				if _, err := p.Complete(t.Context(), tracked); err != nil {
					t.Fatal(err)
				}
				fallback := <-inputs
				data, _ := json.Marshal(fallback)
				if strings.Contains(string(data), "private-") || !adaptive && fallback.Thinking != nil || model.ReplayedBatches(tracked) != 0 {
					t.Fatal("stale reasoning sent after edit")
				}
			})
		}
	}
}

func TestReplayedBatchRequiresUsableWireLayout(t *testing.T) {
	p := mockClient(t, func(http.ResponseWriter, *http.Request) {}, func(e *model.Endpoint) { e.ThinkingBudgetTokens = 2048 })
	q := simpleRequest()
	q.Tools = []model.ToolDefinition{{Name: "lookup", Parameters: json.RawMessage(`{"type":"object"}`)}}
	if _, err := p.endpoint.BindTurn(t.Context(), &q, p.key); err != nil {
		t.Fatal(err)
	}
	calls := []model.ToolCall{{ID: "one", Name: "lookup", Arguments: "{}"}}
	signed := turnBlock{Kind: "thinking", Signature: "sig"}
	use := turnBlock{Kind: "tool_use"}
	for _, tc := range []struct {
		name   string
		recipe []turnBlock
		choice *model.ToolChoice
	}{
		{"missing tool after signature", []turnBlock{signed}, nil},
		{"extra tool", []turnBlock{signed, use, use}, nil},
		{"unsigned", []turnBlock{use}, nil},
		{"forced tool", []turnBlock{signed, use}, &model.ToolChoice{Mode: "required"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := model.TrackReplay(q, true)
			r.ToolChoice = tc.choice
			batch := r.CaptureContinuation("", calls, tc.recipe)
			if batch == nil {
				t.Fatal("missing bound test recipe")
			}
			r.Messages = append(r.Messages, model.Message{Role: api.Assistant, ToolCalls: calls, Continuation: batch},
				model.Message{Role: api.Tool, ToolCallID: "one", Parts: []model.Part{{Text: "receipt"}}})
			body, err := p.body(r, false)
			if err != nil || model.ReplayedBatches(r) != 0 || body.Thinking != nil || body.canContinue() {
				t.Fatalf("unexpected native replay after fallback: %v", err)
			}
		})
	}
}

func TestThinkingModesExclusiveAndSignedReceiptsAtomic(t *testing.T) {
	p := mockClient(t, func(http.ResponseWriter, *http.Request) {}, func(e *model.Endpoint) { e.ThinkingBudgetTokens = 2048 })
	p.endpoint.AdaptiveThinking = true
	if p.endpoint.Validate() == nil {
		t.Fatal("combined manual and adaptive mode accepted")
	}
	q := simpleRequest()
	if _, err := p.endpoint.BindTurn(t.Context(), &q, p.key); err != nil {
		t.Fatal(err)
	}
	calls := []model.ToolCall{{ID: "one", Name: "lookup", Arguments: "{}"}}
	unexpected := "not requested"
	for _, bad := range []block{{Type: "thinking"}, {Type: "redacted_thinking"}, {Type: "thinking", Signature: "sig", Thinking: &unexpected}, {Type: "thinking", Signature: strings.Repeat("a", model.MaxContinuationBytes+1)}} {
		record := newRecorder(&thinking{Display: "omitted"})
		record.start(block{Type: "thinking", Signature: "valid-first"})
		record.start(bad)
		record.start(block{Type: "tool_use"})
		if record.capture(q, calls) != nil {
			t.Fatal("partial or unsolicited private content retained")
		}
	}
}

package openai

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers/internal/model"
)

func TestEncryptedResponsesContinuation(t *testing.T) {
	const reasoning = `{"type":"reasoning","id":"rs_1","encrypted_content":"opaque-private","summary":[],"content":[{"type":"reasoning_text","text":"forbidden"}]}`
	const message = `{"type":"message","role":"assistant","content":[{"type":"output_text","text":"Checking."}]}`
	const call = `{"type":"function_call","id":"fc_1","call_id":"call_1","name":"lookup","arguments":"{}","status":"completed"}`
	const envelope = `{"status":"completed","output":[` + reasoning + "," + message + "," + call + "]}"
	for _, mode := range []string{"unary", "stream", "proxy"} {
		t.Run(mode, func(t *testing.T) {
			requests := make(chan map[string]any, 3)
			c := responsesTestClient(t, "", false, func(w http.ResponseWriter, r *http.Request) {
				var input map[string]any
				if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
					t.Error(err)
					return
				}
				requests <- input
				if input["stream"] != true {
					fmt.Fprint(w, envelope)
					return
				}
				w.Header().Set("Content-Type", "text/event-stream")
				if mode == "proxy" {
					sendResponsesEvents(w,
						`{"type":"response.output_item.done","output_index":0,"item":`+reasoning+"}",
						`{"type":"response.output_item.done","output_index":1,"item":`+message+"}",
						`{"type":"response.output_item.added","output_index":2,"item":{"type":"function_call","id":"fc_1","call_id":"call_1","name":"lookup","arguments":""}}`,
						`{"type":"response.function_call_arguments.done","output_index":2,"item_id":"fc_1","arguments":"{}"}`,
						`{"type":"response.completed","response":{"status":"completed"}}`)
					return
				}
				sendResponsesEvents(w, `{"type":"response.output_text.delta","delta":"Checking."}`, `{"type":"response.completed","response":`+envelope+"}")
			})
			q := responsesTestQuestion()
			q.Tools = []model.ToolDefinition{{Name: "lookup", Parameters: json.RawMessage(`{"type":"object"}`)}}
			var msg model.Message
			if mode == "unary" {
				out, err := c.Complete(t.Context(), q)
				if err != nil {
					t.Fatal(err)
				}
				msg = out.Message
			} else {
				var text string
				err := c.Stream(t.Context(), q, func(d model.ChatDelta) error {
					text += d.Text
					if d.Continuation != nil && d.FinishReason != "tool_calls" {
						t.Error("received partial receipt")
					}
					if d.FinishReason == "tool_calls" {
						msg.ToolCalls = d.ToolCalls
						msg.Continuation = d.Continuation
					}
					return nil
				})
				if err != nil {
					t.Fatal(err)
				}
				msg.Role = api.Assistant
				msg.Parts = []model.Part{{Text: text}}
			}
			first := <-requests
			if first["store"] != false || first["previous_response_id"] != nil {
				t.Fatal("unexpected server retention")
			}
			assertResponsesJSON(t, first["include"], `["reasoning.encrypted_content"]`)
			raw, err := msg.Continuation.MarshalBinary()
			if err != nil || strings.Contains(string(raw), "forbidden") || !strings.Contains(string(raw), "opaque-private") {
				t.Fatal("receipt retained wrong fields")
			}
			msg.Continuation, err = model.ParseContinuation(raw)
			if err != nil {
				t.Fatal(err)
			}
			q.Messages = append(q.Messages, msg, model.Message{Role: api.Tool, ToolCallID: "call_1", Parts: []model.Part{{Text: "result"}}})
			tracked := model.TrackReplay(q, true)
			if _, err = c.Complete(t.Context(), tracked); err != nil {
				t.Fatal(err)
			}
			if model.ReplayedBatches(tracked) != 1 {
				t.Fatal("encrypted tool batch was not counted once")
			}
			wire := <-requests
			assertResponsesJSON(t, wire["input"], `[
      {"type":"message","role":"user","content":[{"type":"input_text","text":"test"}]},
      {"type":"reasoning","id":"rs_1","encrypted_content":"opaque-private","summary":[]},
      {"type":"message","role":"assistant","content":"Checking."},
      {"type":"function_call","id":"fc_1","call_id":"call_1","name":"lookup","arguments":"{}"},
      {"type":"function_call_output","call_id":"call_1","output":"result"}
    ]`)
			q.Model = "another-model"
			tracked = model.TrackReplay(q, true)
			if _, err = c.Complete(t.Context(), tracked); err != nil {
				t.Fatal(err)
			}
			fallback := <-requests
			data, _ := json.Marshal(fallback["input"])
			if strings.Contains(string(data), "opaque-private") || !strings.Contains(string(data), "function_call_output") || model.ReplayedBatches(tracked) != 0 {
				t.Fatal("bad incompatible history projection")
			}
		})
	}
}

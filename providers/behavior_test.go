package providers

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
)

func TestCancelledDuplexDoesNotConsumeOrPublish(t *testing.T) {
	p := Loopback{}
	ctx := context.Background()
	q := ChatRequest{Messages: []Message{{Role: api.User, Parts: []Part{{Text: "hello"}}}}}
	if err := p.Stream(ctx, q, nil); err == nil {
		t.Fatal("missing stream callback")
	}
	s, err := p.Open(ctx, RealtimeOptions{Mode: Voice})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if err := s.Send(cancelled, RealtimeEvent{Kind: Interrupt}); !errors.Is(err, context.Canceled) {
		t.Fatal("accepted frame after cancellation:", err)
	}
	if err := s.Send(ctx, RealtimeEvent{Kind: AudioChunk, Data: []byte{7}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Receive(cancelled); !errors.Is(err, context.Canceled) {
		t.Fatal("delivered frame after cancellation:", err)
	}
	event, err := s.Receive(ctx)
	if err != nil || event.Kind != AudioChunk || len(event.Data) != 1 || event.Data[0] != 7 {
		t.Fatalf("queued frame: %#v, %v", event, err)
	}
}

func TestMalformedResponses(t *testing.T) {
	tests := []struct {
		name, protocol, body string
	}{
		{"unindexed embedding", "openai-embeddings", `{"data":[{"embedding":[2]},{"index":1,"embedding":[1]}]}`},
		{"unequal dimensions", "openai-embeddings", `{"data":[{"index":0,"embedding":[2,3]},{"index":1,"embedding":[1]}]}`},
		{"missing choices", "openai-chat", "data: {}\n\ndata: [DONE]\n\n"},
		{"premature terminator", "openai-chat", "data: [DONE]\n\n"},
		{"unexpected choice", "openai-chat", "data: {\"choices\":[{\"index\":1,\"delta\":{\"content\":\"wrong\"}}]}\n\ndata: [DONE]\n\n"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				fmt.Fprint(w, tt.body)
			}))
			defer server.Close()
			endpoint := Endpoint{Protocol: tt.protocol, BaseURL: server.URL + "/v1", Model: "fixture", Timeout: time.Second, MaxConcurrency: 1}
			client, err := NewOpenAIHTTP(endpoint, server.Client(), nil)
			if err != nil {
				t.Fatal(err)
			}
			if tt.protocol == "openai-embeddings" {
				_, _, err = client.Embed(context.Background(), []string{"first", "second"})
			} else {
				request := ChatRequest{Messages: []Message{{Role: api.User, Parts: []Part{{Text: "hello"}}}}}
				err = client.Stream(context.Background(), request, func(ChatDelta) error {
					t.Error("malformed frame reached the consumer")
					return nil
				})
			}
			if err == nil {
				t.Fatal("malformed response accepted")
			}
		})
	}
}

func TestStreamToolArgumentFragments(t *testing.T) {
	frames := []string{
		`{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"one","function":{"name":"lookup","arguments":"{"}}]}}]}`,
		`{"choices":[{"index":0,"delta":{"tool_calls":[{"index":1,"id":"two","function":{"name":"clock","arguments":"{}"}},{"index":0,"function":{"arguments":"}"}}]}}]}`,
		`{"choices":[{"index":0,"finish_reason":"tool_calls","delta":{}}]}`,
	}
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		for _, frame := range frames {
			fmt.Fprintf(w, "data: %s\n\n", frame)
		}
		fmt.Fprint(w, "data: [DONE]\n\n")
	}))
	defer s.Close()
	p, err := NewOpenAIHTTP(Endpoint{Protocol: "openai-chat", BaseURL: s.URL, Model: "fixture", Timeout: time.Second, MaxConcurrency: 1}, s.Client(), nil)
	if err != nil {
		t.Fatal(err)
	}
	request := ChatRequest{Messages: []Message{{Role: api.User, Parts: []Part{{Text: "run both"}}}}}
	var fragments []ToolDelta
	var finish string
	err = p.Stream(context.Background(), request, func(d ChatDelta) error {
		fragments = append(fragments, d.Tools...)
		finish = d.FinishReason
		return nil
	})
	if err != nil || finish != "tool_calls" || len(fragments) != 3 {
		t.Fatalf("fragments=%v finish=%s err=%v", fragments, finish, err)
	}
	if fragments[0].Index != 0 || fragments[0].ID != "one" || fragments[1].Index != 1 || fragments[1].ID != "two" ||
	fragments[2].Index != 0 || fragments[0].Arguments + fragments[2].Arguments != "{}" || fragments[1].Arguments != "{}" {
		t.Fatalf("lost tool argument fragment association: %#v", fragments)
	}
}

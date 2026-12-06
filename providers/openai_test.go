package providers

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"github.com/lamp-agent/lampos/api"
)

func TestStreamingHTTP(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" || r.Header.Get("Authorization") != "Bearer fixture" {
			t.Error("incorrect route or credential")
		}
		b, err := io.ReadAll(r.Body)
		if err != nil || !strings.Contains(string(b), "image_url") || !strings.Contains(string(b), "include_usage") {
			t.Error("missing multimodal request or usage")
		}
		fmt.Fprint(w, ": comment\n\ndata: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: {\"choices\":[],\"usage\":{\"prompt_tokens\":4,\"completion_tokens\":1}}\n\ndata: [DONE]\n\n")
	}))
	defer srv.Close()
	p, e := NewOpenAIHTTP(Endpoint{Protocol: "openai-chat", BaseURL: srv.URL + "/v1", APIKeyEnv: "KEY", Model: "fixture", Timeout: time.Second, MaxConcurrency: 1}, srv.Client(), func(string) string {
		return "fixture"
	})
	if e != nil {
		t.Fatal(e)
	}
	var out []ChatDelta
	e = p.Stream(context.Background(), ChatRequest{Messages: []Message{{Role: api.User, Parts: []Part{{Text: "describe"}, {ImageURL: "https://example.test/i"}}}}}, func(d ChatDelta) error {
		out = append(out, d)
		return nil
	})
	if e != nil || len(out) != 2 || out[0].Text != "ok" || out[1].Usage == nil || out[1].Usage.InputTokens != 4 {
		t.Fatal(out, e)
	}
}

func TestNonStreamingChatAndEmbeddings(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/chat/completions":
			fmt.Fprint(w, `{"choices":[{"message":{"role":"assistant","content":null,"tool_calls":[{"id":"c1","function":{"name":"weather","arguments":"{}"}}]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":5,"completion_tokens":3}}`)
		case "/v1/embeddings":
			fmt.Fprint(w, `{"data":[{"index":1,"embedding":[2]},{"index":0,"embedding":[1]}],"usage":{"prompt_tokens":3}}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	endpoint := Endpoint{Protocol: "openai-chat", BaseURL: server.URL + "/v1", Model: "fixture", Timeout: time.Second, MaxConcurrency: 1}
	chat, err := NewOpenAIHTTP(endpoint, server.Client(), nil)
	if err != nil {
		t.Fatal(err)
	}
	reply, err := chat.Complete(context.Background(), ChatRequest{
		Messages: []Message{{Role: api.User, Parts: []Part{{Text: "weather?"}}}},
		Tools: []ToolDefinition{{Name: "weather", Parameters: []byte(`{"type":"object"}`)}},
	})
	if err != nil || len(reply.Message.ToolCalls) != 1 || reply.Message.ToolCalls[0].Name != "weather" || reply.Usage.OutputTokens != 3 {
		t.Fatal(reply, err)
	}
	endpoint.Protocol = "openai-embeddings"
	embed, err := NewOpenAIHTTP(endpoint, server.Client(), nil)
	if err != nil {
		t.Fatal(err)
	}
	vectors, usage, err := embed.Embed(context.Background(), []string{"one", "two"})
	if err != nil || len(vectors) != 2 || vectors[0][0] != 1 || vectors[1][0] != 2 || usage.InputTokens != 3 {
		t.Fatal(vectors, usage, err)
	}
}

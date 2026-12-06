package providers

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
)

func TestStreamOnlyExportsExplicitPublicSummary(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprintln(w, `data: {"choices":[{"delta":{"reasoning_content":"private","reasoning":"private"}}]}`)
		fmt.Fprintln(w)
		fmt.Fprintln(w, `data: {"choices":[{"delta":{"reasoning_summary":"Public progress.","content":"Answer."},"finish_reason":"stop"}]}`)
		fmt.Fprint(w, "\ndata: [DONE]\n\n")
	}))
	defer server.Close()
	provider, err := NewOpenAIHTTP(Endpoint{Protocol: "openai-chat", BaseURL: server.URL, Model: "fixture", Timeout: time.Second, MaxConcurrency: 1}, server.Client(), nil)
	if err != nil {
		t.Fatal(err)
	}
	var public, answer string
	err = provider.Stream(t.Context(), ChatRequest{Messages: []Message{{Role: api.User, Parts: []Part{{Text: "test"}}}}}, func(d ChatDelta) error {
		public += d.PublicSummary
		answer += d.Text
		return nil
	})
	if err != nil || public != "Public progress." || answer != "Answer." {
		t.Fatalf("public=%q answer=%q err=%v", public, answer, err)
	}
}

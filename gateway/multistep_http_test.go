package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers"
)

func TestJSONTurnReturnsFinalAnswerAndRecordsUsagePerStep(t *testing.T) {
	var requests atomic.Int32
	model := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		if requests.Add(1) == 1 {
			fmt.Fprintln(w, `data: {"choices":[{"index":0,"delta":{"content":"Checking. ","tool_calls":[{"index":0,"id":"one","type":"function","function":{"name":"current_time","arguments":"{}"}}]},"finish_reason":"tool_calls"}]}`)
			fmt.Fprintln(w)
			fmt.Fprintln(w, `data: {"choices":[],"usage":{"prompt_tokens":19,"completion_tokens":5,"total_tokens":24}}`)
		} else {
			fmt.Fprintln(w, `data: {"choices":[{"index":0,"delta":{"content":"Ready."},"finish_reason":"stop"}]}`)
			fmt.Fprintln(w)
			fmt.Fprintln(w, `data: {"choices":[],"usage":{"prompt_tokens":24,"completion_tokens":3,"total_tokens":27}}`)
		}
		fmt.Fprint(w, "\ndata: [DONE]\n\n")
	}))
	defer model.Close()

	file, err := os.Open("../deploy/configs/lamp.dev.yaml")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	cfg, err := Load(file, func(string) string { return "" })
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("LAMP_USER_TOKEN", "test-multistep")
	t.Setenv("LAMP_CALL_SIGNING_KEY", "")
	textEndpoint := cfg.Providers.Endpoints["text"]
	textEndpoint.BaseURL = model.URL + "/v1"
	cfg.Providers.Endpoints["text"] = textEndpoint
	s, err := newService(context.Background(), cfg, Roles{true, true, true}, slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	h := s.handler(func() bool { return true })
	response := requestAPI(t, h, "POST", "/v1/me/dot/messages", "test-multistep", `{"text":"check the time"}`, "", 200)
	var reply struct {
		ID string `json:"session_id"`
		Text string `json:"text"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &reply); err != nil || reply.Text != "Ready." || requests.Load() != 2 {
		t.Fatalf("invalid final response %s, model requests %d", response.Body, requests.Load())
	}
	response = requestAPI(t, h, "GET", "/v1/sessions/"+reply.ID+"/history", "test-multistep", "", "", 200)
	var history []eventInfo
	if err := json.Unmarshal(response.Body.Bytes(), &history); err != nil || len(history) != 4 {
		t.Fatalf("invalid history %s", response.Body)
	}
	want := []providers.Usage{{}, {InputTokens: 19, OutputTokens: 5}, {}, {InputTokens: 24, OutputTokens: 3}}
	for i, e := range history {
		if e.InputTokens != uint64(want[i].InputTokens) || e.OutputTokens != uint64(want[i].OutputTokens) {
			t.Fatalf("event %d: token counts %d/%d", e.Seq, e.InputTokens, e.OutputTokens)
		}
	}
	if history[1].Role != api.Assistant || history[2].Role != api.Tool || history[3].Text != reply.Text {
		t.Fatalf("unexpected tool transcript or final answer: %s", response.Body)
	}
}

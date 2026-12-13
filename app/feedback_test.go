package app

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

// The gateway owns idempotency and validates the reason. The BFF must not
// rewrite a retry, preempt it locally, or persist a user's vote as a message.
func TestRunFeedbackRelay(t *testing.T) {
	const path = "/runs/f7916e2b-04af-42d4-930f-4d0a6157c908/feedback"
	const vote = `{"rating":"negative","reason":"wrong_tool"}`
	steps := []struct {
		body   string
		status int
		code   string
	}{
		{vote, 204, ""},
		{vote, 204, ""},
		{`{"rating":"negative"}`, 204, ""},
		{`{"rating":"negative","reason":"missed_context"}`, 409, "conflict"},
		{`{"rating":"negative","reason":null}`, 400, "invalid_request"},
		{`{"rating":"negative","reason":"incorrect_answer","reason":"wrong_tool"}`, 400, "invalid_request"},
	}
	var seen atomic.Int32
	gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		i := int(seen.Add(1)) - 1
		if i >= len(steps) || r.Method != "POST" || r.URL.RequestURI() != "/v1/agent-api"+path ||
			r.Header.Get("Authorization") != "Bearer participant" || r.Header.Get("X-Lamp-App-Key") != "" {
			t.Error("unexpected feedback request or viewer")
			w.WriteHeader(403)
			return
		}
		step := steps[i]
		raw, err := io.ReadAll(r.Body)
		if err != nil || string(raw) != step.body {
			t.Errorf("feedback body changed at request %d", i)
		}
		w.WriteHeader(step.status)
		if step.code != "" {
			io.WriteString(w, `{"code":"`+step.code+`","message":"private diagnostic"}`)
		}
	}))
	defer gw.Close()
	bff, err := Open(t.Context(), Config{GatewayURL: gw.URL, ViewDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer bff.Close()
	before := bff.store.local.Stats()
	anonymous := httptest.NewRecorder()
	bff.ServeHTTP(anonymous, httptest.NewRequest("POST", "/bff/v1"+path, strings.NewReader(vote)))
	if anonymous.Code != 401 || seen.Load() != 0 {
		t.Fatal("anonymous feedback reached the gateway")
	}
	for i, step := range steps {
		req := httptest.NewRequest("POST", "/bff/v1"+path, strings.NewReader(step.body))
		req.Header.Set("Authorization", "Bearer participant")
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		bff.ServeHTTP(w, req)
		if w.Code != step.status || int(seen.Load()) != i+1 {
			t.Fatalf("request %d: HTTP %d, %d gateway requests", i, w.Code, seen.Load())
		}
		if step.code == "" {
			if w.Body.Len() != 0 {
				t.Fatal("unexpected feedback response body")
			}
			continue
		}
		var problem struct {
			Code string `json:"code"`
		}
		if json.Unmarshal(w.Body.Bytes(), &problem) != nil || problem.Code != step.code || strings.Contains(w.Body.String(), "private") {
			t.Fatalf("request %d: unexpected public feedback error", i)
		}
	}
	after := bff.store.local.Stats()
	if after.TxStats.GetWrite() != before.TxStats.GetWrite() {
		t.Fatal("feedback wrote to the presentation journal")
	}
}

package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	bench "github.com/lamp-agent/lampos/benchmarks/specialists"
)

// Exercise the operator-facing command, blueprint precondition, delegation
// and provider transport. One wrong model answer must survive to the grader.
func TestSpecialistCLIActuallyGradesNativeAgentResponses(t *testing.T) {
	t.Setenv("LAMP_EVAL_AGENT_DSN", "")
	tasks, err := bench.Tasks("sys.deep-researcher")
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	model := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" {
			http.NotFound(w, r)
			return
		}
		var req struct {
			Messages []struct {
				Role    string
				Content json.RawMessage
			}
		}
		if json.NewDecoder(r.Body).Decode(&req) != nil || len(req.Messages) == 0 {
			http.Error(w, "bad request", 400)
			return
		}
		last := req.Messages[len(req.Messages)-1]
		if last.Role != "user" || !bytes.Contains(last.Content, []byte("synthesis detail")) || bytes.Contains(last.Content, []byte(`\"gold\":`)) {
			http.Error(w, "missing graded task", 400)
			return
		}
		for i, task := range tasks {
			var input struct{ Start string }
			if json.Unmarshal(task.Input, &input) != nil || !bytes.Contains(last.Content, []byte(input.Start)) {
				continue
			}
			a, e := bench.Reference(r.Context(), task)
			if e != nil {
				http.Error(w, "bad task", 400)
				return
			}
			if i == 0 {
				a.Output = json.RawMessage(`{"answer":"invented","citations":[]}`)
			}
			envelope, _ := json.Marshal(map[string]any{"status": "COMPLETED", "executive_summary": "archive reviewed", "confidence": 0.9, "citations": []string{}, "detail": string(a.Output)})
			delta, _ := json.Marshal(map[string]string{"content": string(envelope)})
			w.Header().Set("Content-Type", "text/event-stream")
			calls.Add(1)
			fmt.Fprintf(w, "data: {\"model\":\"test\",\"choices\":[{\"delta\":%s,\"finish_reason\":\"stop\"}]}\n\ndata: {\"choices\":[],\"usage\":{\"prompt_tokens\":90,\"completion_tokens\":10,\"total_tokens\":100}}\n\ndata: [DONE]\n\n", delta)
			return
		}
		http.Error(w, "unknown task", 400)
	}))
	defer model.Close()
	raw, err := os.ReadFile("../../deploy/configs/lamp.dev.yaml")
	if err != nil {
		t.Fatal(err)
	}
	raw = bytes.ReplaceAll(raw, []byte("http://127.0.0.1:8081/v1"), []byte(model.URL+"/v1"))
	cfg := filepath.Join(t.TempDir(), "eval.yaml")
	if err = os.WriteFile(cfg, raw, 0600); err != nil {
		t.Fatal(err)
	}
	args := []string{"specialists", "--agent", "sys.deep-researcher", "--live", "--config", cfg, "--baseline-check", "--agent-version"}
	var md bytes.Buffer
	if err = command(t.Context(), append(args, "2"), &md, &md); err == nil || calls.Load() != 0 {
		t.Fatalf("wrong revision requested: %v, %d calls", err, calls.Load())
	}
	md.Reset()
	err = command(t.Context(), append(args, "1"), &md, &md)
	if err == nil || !strings.Contains(err.Error(), "baseline gate failed") || calls.Load() != int32(len(tasks)) || !strings.Contains(md.String(), "native agent") || !strings.Contains(md.String(), "3/4") || !strings.Contains(md.String(), tasks[0].ID) {
		t.Fatalf("unexpected grade with %d model calls: %v\n%s", calls.Load(), err, md.String())
	}
}

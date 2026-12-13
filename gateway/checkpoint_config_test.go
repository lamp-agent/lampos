package gateway

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/providers"
)

func TestCheckpointRuntimeConfiguration(t *testing.T) {
	ctx := t.Context()
	env := make(map[string]string)
	getenv := func(key string) string { return env[key] }
	configure := func(memory bool) engine.Config {
		t.Helper()
		var cfg engine.Config
		if err := configureCheckpoints(&cfg, memory, getenv); err != nil {
			t.Fatal(err)
		}
		return cfg
	}
	if cfg := configure(false); cfg.LegacyCheckpointWrites || cfg.Continuations != nil {
		t.Fatal("persistent runtime accepted private state without keys")
	}
	ephemeral := configure(true)
	in, aad := []byte("synthetic replay payload"), []byte("owner")
	encoded, err := ephemeral.Continuations.Seal(ctx, aad, in)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = configure(true).Continuations.Open(ctx, aad, encoded); err == nil {
		t.Fatal("two memory fixtures shared a secret")
	}
	keys, _ := json.Marshal(map[string]any{"active": "t1", "keys": map[string][]byte{"t1": bytes.Repeat([]byte{1}, 32)}})
	env["LAMP_REASONING_KEYS"] = string(keys)
	env["LAMP_RUN_CHECKPOINT_WRITE_VERSION"] = "0"
	cfg := configure(false)
	if !cfg.LegacyCheckpointWrites {
		t.Fatal("legacy writer flag ignored")
	}
	encoded, err = cfg.Continuations.Seal(ctx, aad, in)
	if err != nil {
		t.Fatal(err)
	}
	env["LAMP_RUN_CHECKPOINT_WRITE_VERSION"] = "1"
	got, err := configure(false).Continuations.Open(ctx, aad, encoded)
	if err != nil || !bytes.Equal(got, in) {
		t.Fatal("configured replicas did not share the replay key", err)
	}
	env["LAMP_RUN_CHECKPOINT_WRITE_VERSION"] = "2"
	if configureCheckpoints(&engine.Config{}, false, getenv) == nil {
		t.Fatal("unsupported checkpoint writer version accepted")
	}
	delete(env, "LAMP_RUN_CHECKPOINT_WRITE_VERSION")
	overlap, _ := json.Marshal(map[string]any{"active": "new", "keys": map[string][]byte{
		"new": bytes.Repeat([]byte{2}, 32), "renamed": bytes.Repeat([]byte{1}, 32),
	}})
	env["LAMP_ENVELOPE_KEYS"] = string(overlap)
	if configureCheckpoints(&engine.Config{}, false, getenv) == nil {
		t.Fatal("reused credential ring accepted")
	}
	env["LAMP_REASONING_KEYS"] = "malformed"
	if configureCheckpoints(&engine.Config{}, false, getenv) == nil {
		t.Fatal("malformed replay keys accepted")
	}
}

func TestPrivateContinuationThroughGateway(t *testing.T) {
	t.Setenv("LAMP_RUN_CHECKPOINT_WRITE_VERSION", "1")
	t.Setenv("LAMP_REASONING_KEYS", "")
	const owner = "alice-secret"
	const private = "opaque-provider-item"
	var requests atomic.Int32
	model := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		n := requests.Add(1)
		if err != nil || r.URL.Path != "/v1/responses" ||
			bytes.Contains(body, []byte(private)) != (n == 2) ||
			n == 2 && !bytes.Contains(body, []byte("function_call_output")) {
			t.Errorf("unexpected private continuation or receipt on request %d", n)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		output := `[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"ready"}]}]`
		if n == 1 {
			output = `[{"type":"reasoning","id":"rs_one","encrypted_content":"` + private + `","summary":[]},{"type":"function_call","id":"fc_one","call_id":"call_one","name":"search_memory","arguments":"{\"query\":\"coffee\"}","status":"completed"}]`
		}
		fmt.Fprintf(w, "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"output\":%s}}\n\n", output)
	}))
	t.Cleanup(model.Close)
	h := testAPIWithChat(t, Roles{Gateway: true, Harness: true, Realtime: true},
		providers.Endpoint{Protocol: "openai-responses", Model: "fixture", BaseURL: model.URL, MaxConcurrency: 1, Timeout: 5 * time.Second})
	var boot struct {
		Primary sessionInfo `json:"primary_session"`
	}
	response := requestAPI(t, h, "POST", "/v1/me/bootstrap", owner, "", "", 200)
	if err := json.Unmarshal(response.Body.Bytes(), &boot); err != nil {
		t.Fatal(err)
	}
	for _, body := range []string{`{"text":"check coffee"}`, `{"text":"next turn"}`} {
		sse := requestAPI(t, h, "POST", "/v1/me/dot/messages", owner, body, "text/event-stream", 200)
		if bytes.Contains(sse.Body.Bytes(), []byte(private)) || !bytes.Contains(sse.Body.Bytes(), []byte("turn.completed")) {
			t.Fatal("private state exposed or turn incomplete")
		}
	}
	history := requestAPI(t, h, "GET", "/v1/sessions/"+boot.Primary.ID+"/history", owner, "", "", 200)
	if requests.Load() != 3 || bytes.Contains(history.Body.Bytes(), []byte(private)) || !bytes.Contains(history.Body.Bytes(), []byte("ready")) {
		t.Fatal("unexpected model invocation count or invalid public history")
	}
}

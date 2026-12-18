package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/graders"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/quota"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

func TestToolContinuationPolicy(t *testing.T) {
	ring, _ := json.Marshal(map[string]any{"active": "test", "keys": map[string][]byte{"test": bytes.Repeat([]byte{1}, 32)}})
	for _, tt := range []struct {
		declared, keys, writer, want string
	}{
		{"", "", "", "disabled"},
		{"", string(ring), "", "checkpoint"},
		{"disabled", string(ring), "0", "disabled"},
		{"checkpoint", string(ring), "1", "checkpoint"},
		{"checkpoint", "", "1", ""},
		{"checkpoint", string(ring), "0", ""},
		{"disabled", string(ring), "1", ""},
	} {
		cfg := Config{Storage: StorageConfig{Driver: "postgres"}, Durable: DurableConfig{ToolContinuationMode: tt.declared}}
		env := map[string]string{"LAMP_REASONING_KEYS": tt.keys, "LAMP_RUN_CHECKPOINT_WRITE_VERSION": tt.writer}
		mode, err := cfg.runtimeCheckpoints(&engine.Config{}, func(key string) string { return env[key] })
		if mode != tt.want || (err != nil) != (tt.want == "") {
			t.Errorf("declared=%q configured=%t writer=%q, mode=%q err=%v", tt.declared, tt.keys != "", tt.writer, mode, err)
		}
	}
	if _, err := Load(strings.NewReader("listen: 127.0.0.1:8070\ndurable:\n  tool_continuation_mode: automatic\n"), func(string) string { return "" }); err == nil || !strings.Contains(err.Error(), "tool_continuation_mode") {
		t.Fatalf("unknown mode accepted: %v", err)
	}
}

func TestEmbeddedToolReplayUsesRuntimeMode(t *testing.T) {
	path := filepath.Join("..", "deploy", "configs", "lamp.loopback.yaml")
	t.Setenv("LAMP_REASONING_KEYS", "")
	for _, writer := range []string{"1", "0"} {
		t.Setenv("LAMP_RUN_CHECKPOINT_WRITE_VERSION", writer)
		env, err := OpenEmbeddedEvalEnvironment(t.Context(), path, "hermetic")
		if err != nil {
			t.Fatal(err)
		}
		if got := env.ToolContinuationMode(); (got == "checkpoint") != (writer == "1") {
			t.Errorf("writer %q got %q", writer, got)
		}
		if err := env.Close(); err != nil {
			t.Fatal(err)
		}
	}
	// An independent offline service consumes only the shared declaration.
	t.Setenv("LAMP_REASONING_KEYS", "not a valid ring")
	t.Setenv("LAMP_RUN_CHECKPOINT_WRITE_VERSION", "1")
	env, err := OpenEvalEnvironment(t.Context(), path, "hermetic")
	if err != nil {
		t.Fatal(err)
	}
	if env.ToolContinuationMode() != "" {
		t.Error("offline worker used an undeclared Runtime policy")
	}
	if err := env.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestToolTrialRejectsSharedQueue(t *testing.T) {
	for _, repo := range []store.Repository{store.NewMemory(), store.NewPostgres(nil)} {
		e := EvalTrial{Repository: repo, Options: TrialOptions{Repository: repo, agent: &registry.Snapshot{}, arena: true, checkAgent: func(context.Context) error { return nil }}}
		var cfg engine.Config
		if err := e.configureFixtureQueue(&cfg); err == nil || cfg.Durable != nil {
			t.Fatal("admitted fixture on shared store")
		}
	}
}

func TestCreatorToolContinuationReceipts(t *testing.T) {
	for _, mode := range []string{continuationDisabled, continuationCheckpoint} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			const name = "invoice_status"
			const private = "private-assistant-proof"
			// The next user question must start a new run without the previous
			// assistant's continuation, even when the visible tool result remains.
			test := wire.AgentSuiteCase{ID: "invoice", Prompt: "Check invoice 5", Followups: []string{"Thanks, finish."}, Answer: "done",
				ToolCalls: []wire.AgentToolFixture{{Turn: 1, Name: name, Arguments: `{"id":"5"}`, Result: `{"paid":true}`}}}
			s, _, o, agent, in := creatorEvalWorkerFixture(t, test)
			spec := api.RemoteToolSpec{Name: name, Type: api.RemoteHTTP, Description: "Read invoice", EndpointURL: "https://not-contacted.invalid/order", SigningSecret: "DUMMY_REF", SideEffectClass: api.ReadOnly, ParametersSchema: json.RawMessage(`{"type":"object","properties":{"id":{"type":"string"}},"required":["id"]}`)}
			v, err := registry.NewPostgres(s.db).Publish(ctx, o, agent, registry.Version{SystemPrompt: "Use the invoice tool.", MemoryPolicy: registry.NoMemory, RemoteTools: []api.RemoteToolSpec{spec}}, 1)
			if err != nil {
				t.Fatal(err)
			}
			in.AgentVersion = v.Version
			s.interopLedger = quota.NewMemory()
			s.toolContinuationMode = mode
			var requests atomic.Int32
			model := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				n := 1 + (requests.Add(1)-1)%3
				raw, err := io.ReadAll(r.Body)
				if err != nil || r.URL.Path != "/v1/responses" || bytes.Contains(raw, []byte(private)) != (n == 2 && mode == continuationCheckpoint) ||
					n == 2 && !bytes.Contains(raw, []byte("function_call_output")) || bytes.Contains(raw, []byte("DUMMY_REF")) {
					t.Errorf("wrong tool history on inference %d", n)
				}
				out := `[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"done"}]}]`
				if n == 1 {
					out = `[{"type":"reasoning","id":"rs_priv","encrypted_content":"` + private + `","summary":[]},{"type":"function_call","id":"fc_one","call_id":"call_one","name":"invoice_status","arguments":"{\"id\":\"5\"}","status":"completed"}]`
				}
				w.Header().Set("Content-Type", "text/event-stream")
				fmt.Fprintf(w, "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"output\":%s,\"usage\":{\"input_tokens\":12,\"output_tokens\":3}}}\n\n", out)
			}))
			t.Cleanup(model.Close)
			cl, err := newClients(providers.Config{Endpoints: map[string]providers.Endpoint{
				"trial": {Protocol: "openai-responses", BaseURL: model.URL, Model: "invoice-test", ReasoningEffort: "low", Timeout: 5 * time.Second, MaxConcurrency: 1},
				"aux":   {Protocol: "loopback", Model: "fixture", Timeout: time.Second, MaxConcurrency: 1},
			}, Routes: map[providers.Role][]string{providers.DotChat: {"trial"}, providers.Worker: {"trial"}, providers.Compactor: {"aux"}, providers.Judge: {"aux"}, providers.DotRealtime: {"aux"}, providers.MemoryEmbedding: {"aux"}}}, func(string) string { return "" })
			if err != nil {
				t.Fatal(err)
			}
			job, err := s.createAgentEvalJob(ctx, o, agent, in)
			if err != nil {
				t.Fatal(err)
			}
			claim, err := s.claimEvalCase(ctx)
			if err != nil || claim == nil {
				t.Fatal("missing claim", err)
			}
			if err := s.executeEvalCase(ctx, cl, *claim); err != nil {
				t.Fatal(err)
			}
			report, err := s.getAgentEvalJob(ctx, o, agent, job.ID)
			if err != nil || len(report.Cases) != 1 {
				t.Fatal("missing case", err)
			}
			record := report.Cases[0]
			want := 0
			if mode == continuationCheckpoint {
				want = 1
			}
			if requests.Load() != 3 || record.Status != "PASSED" || record.ContinuationMode != mode || record.ReplayedBatches == nil || *record.ReplayedBatches != want ||
				record.Model != "invoice-test" || record.ReasoningEffort != "low" || record.Steps != 3 || record.ToolCallsMatched != 1 {
				t.Fatalf("unexpected receipt: status=%q code=%q model=%q effort=%q mode=%q count=%v steps=%d requests=%d", record.Status, record.ErrorCode, record.Model, record.ReasoningEffort, record.ContinuationMode, record.ReplayedBatches, record.Steps, requests.Load())
			}
			raw, _ := json.Marshal(report)
			if bytes.Contains(raw, []byte(private)) || bytes.Contains(raw, []byte("opaque_reasoning")) {
				t.Fatal("private state in report")
			}
			t.Run("arena", func(t *testing.T) {
				dsn, cache := os.Getenv("LAMP_TEST_ARENA_SEPARATE_DSN"), os.Getenv("LAMP_TEST_VALKEY_ADDR")
				if dsn == "" || cache == "" {
					t.Skip("requires separate Arena database and Valkey")
				}
				t.Setenv("LAMP_EVAL_MIGRATIONS_DIR", filepath.Join("..", "deploy", "postgres", "migrations"))
				t.Setenv("LAMP_EVAL_POSTGRES_DSN", dsn)
				t.Setenv("LAMP_EVAL_VALKEY_ADDR", cache)
				ctx := t.Context()
				env, err := OpenEvalEnvironment(ctx, "", "postgres-valkey")
				if err != nil {
					t.Fatal(err)
				}
				defer func() {
					if err := env.Close(); err != nil {
						t.Error(err)
					}
				}()
				if err := env.VerifyArenaIsolation(ctx, s.db); err != nil {
					t.Fatal(err)
				}
				env.Trial.Options.toolContinuationMode = mode
				env.Trial.Options.Chat = cl.chatFor
				bind := env.ArenaDrivers(s.agents, skillbundle.NewMemory(), func(context.Context, api.Scope, string) (wire.Policy, error) { return wire.Policy{Enabled: true}, nil })
				cases, err := claim.suite.TargetedCases()
				var selected eval.Case
				if err != nil || len(cases) != 1 || json.Unmarshal(cases[0], &selected) != nil {
					t.Fatal("missing sealed case", err)
				}
				for i := 0; i < 2; i++ {
					version := v
					if i > 0 {
						version.Version++
						version.SystemPrompt += " Check the invoice carefully."
					}
					blueprint, err := json.Marshal(version)
					if err != nil {
						t.Fatal(err)
					}
					target := eval.AgentTarget{AgentID: agent, AgentVersion: version.Version}
					driver, err := bind(ctx, o, target, blueprint)
					if err != nil {
						t.Fatal("bind isolated tool actor", err)
					}
					out, err := driver.RunEpisode(ctx, eval.EpisodeRequest{Mode: "agent-api", Trial: 1, AgentTarget: target, Input: selected.Input, Category: selected.Category, CaseID: selected.ID})
					if err != nil {
						t.Fatal("isolated tool episode", err)
					}
					grade, err := (graders.Pipeline{}).GradeEpisode(ctx, selected, out)
					trace, _ := json.Marshal(out.Trace)
					if err != nil || !grade.Passed || grade.Criteria["fixture_calls"] != 1 || out.AgentTarget != target || out.RunID == "" || bytes.Contains(trace, []byte(private)) {
						t.Fatal("incorrect Arena evidence", err)
					}
				}
				if requests.Load() != 9 {
					t.Fatalf("got %d requests for creator, baseline and candidate", requests.Load())
				}
			})
		})
	}
}

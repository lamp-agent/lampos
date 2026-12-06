package gateway

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/outbox"
	"github.com/lamp-agent/lampos/app"
	"github.com/lamp-agent/lampos/computer/guestd"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/quota"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/harness/swarm"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/outbox"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/providers/openai"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

const (
	privateQuestion   = "Review the private draft for nia@example.invalid"
	privateToolResult = "internal-report-contents-7af39"
	parentAgent       = "trace-coordinator"
	reviewerAgent     = "trace-reviewer"
)

// The fixture grants exactly one read on a private h2c guestd listener.
// It never executes a command on the machine running the test.
type reportTool struct {
	client *guestd.Client
	owner  api.Scope
}

func (tool reportTool) List(context.Context, api.Scope) ([]providers.ToolDefinition, error) {
	return []providers.ToolDefinition{{Name: "read_report", Description: "Read the draft", Parameters: json.RawMessage(`{"type":"object","additionalProperties":false}`)}}, nil
}

func (tool reportTool) Invoke(ctx context.Context, owner api.Scope, c providers.ToolCall) (json.RawMessage, error) {
	if c.Name != "read_report" || owner != tool.owner {
		return nil, api.ErrForbidden
	}
	f, err := tool.client.ReadFile(ctx, "draft.txt")
	if err != nil {
		return nil, err
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, 1024))
	if err != nil {
		return nil, err
	}
	return json.Marshal(string(raw))
}

func startReportTool(t *testing.T, owner api.Scope) reportTool {
	t.Helper()
	cfg := guestd.Config{InstanceID: "traced-guest", Token: newUUID(), Workspace: t.TempDir(), StateDir: filepath.Join(t.TempDir(), "state")}
	if err := os.WriteFile(filepath.Join(cfg.Workspace, "draft.txt"), []byte(privateToolResult), 0600); err != nil {
		t.Fatal(err)
	}
	guest, err := guestd.New(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- guest.Serve(l) }()
	t.Cleanup(func() {
		if e := guest.Close(); e != nil {
			t.Error(e)
		}
		if e := <-done; e != nil && !errors.Is(e, http.ErrServerClosed) {
			t.Error(e)
		}
	})
	client, err := guestd.NewClient(cfg.InstanceID, cfg.Token, func(ctx context.Context) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", l.Addr().String())
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	return reportTool{client, owner}
}

// Use the production streaming adapter. Each response depends on the receipt
// from the previous step, including the real guest read and both child results.
func waterfallModel(w http.ResponseWriter, r *http.Request) {
	var request struct {
		Messages []struct {
			Role       string
			Content    json.RawMessage
			ToolCallID string `json:"tool_call_id"`
		}
	}
	if json.NewDecoder(r.Body).Decode(&request) != nil || len(request.Messages) == 0 {
		http.Error(w, "missing messages", 400)
		return
	}
	m := request.Messages[len(request.Messages)-1]
	finish := "stop"
	delta := map[string]any{}
	call := func(id, name string, args any) {
		finish = "tool_calls"
		raw, _ := json.Marshal(args)
		delta["tool_calls"] = []any{map[string]any{"index": 0, "id": id, "type": "function", "function": map[string]string{"name": name, "arguments": string(raw)}}}
	}
	switch {
	case m.ToolCallID == "read" && bytes.Contains(m.Content, []byte(privateToolResult)):
		tasks := swarm.Request{Policy: "ALL", TimeoutSec: 60}
		for _, key := range []string{"north", "south"} {
			tasks.Tasks = append(tasks.Tasks, swarm.Task{Key: key, Agent: reviewerAgent, Prompt: "Inspect " + key, MaxTokens: 10000})
		}
		call("reviews", "spawn_swarm", tasks)
	case m.ToolCallID == "reviews" && bytes.Contains(m.Content, []byte("north checked")) && bytes.Contains(m.Content, []byte("south checked")):
		delta["content"] = "Reviewed."
	case m.Role == "user" && bytes.Contains(m.Content, []byte("Inspect north")):
		delta["content"] = "north checked"
	case m.Role == "user" && bytes.Contains(m.Content, []byte("Inspect south")):
		delta["content"] = "south checked"
	case m.Role == "user" && bytes.Contains(m.Content, []byte(privateQuestion)):
		call("read", "read_report", struct{}{})
	default:
		http.Error(w, "unexpected step", 400)
		return
	}
	b, _ := json.Marshal(delta)
	w.Header().Set("Content-Type", "text/event-stream")
	fmt.Fprintf(w, `data: {"model":"traced-model","choices":[{"index":0,"delta":%s,"finish_reason":%q}]}

data: {"choices":[],"usage":{"prompt_tokens":30,"completion_tokens":4,"total_tokens":34,"prompt_tokens_details":{"cached_tokens":17}}}

data: [DONE]

`, b, finish)
}

func TestPostgresTelemetryWaterfall(t *testing.T) {
	t.Setenv("LAMP_ENVELOPE_KEYS", `{"active":"fixture","keys":{"fixture":"AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8="}}`)
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN to run the cross-plane trace test")
	}
	dsn = agentFixturePostgres(t, dsn)
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "memory")
	const testBudget = 35 * time.Second
	ctx, cancel := context.WithTimeout(t.Context(), testBudget)
	defer cancel()
	obs, err := telemetry.Init(ctx, "lamp-waterfall", telemetry.Config{Exporter: "memory"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		closeCtx, stop := context.WithTimeout(context.Background(), 3*time.Second)
		defer stop()
		if e := obs.Shutdown(closeCtx); e != nil {
			t.Error(e)
		}
	})
	anchor := time.Now()
	keys, err := identity.NewDevelopmentAuthoritiesWithClock(func() time.Time {
		return anchor.Add(time.Since(anchor))
	})
	if err != nil {
		t.Fatal(err)
	}
	openDB := func() *sql.DB {
		t.Helper()
		db, e := sql.Open("postgres", dsn)
		if e != nil {
			t.Fatal("open PostgreSQL test pool")
		}
		t.Cleanup(func() { db.Close() })
		return db
	}
	db := openDB()
	repo := store.NewPostgres(db)
	owner := api.Scope{TenantID: "app.trace", UserID: "account"}
	if _, _, err = repo.EnsureDot(ctx, owner); err != nil {
		t.Fatal(err)
	}
	catalog := registry.NewPostgres(db)
	publish := func(id string, v registry.Version) {
		t.Helper()
		if _, e := catalog.Create(ctx, owner, registry.Definition{ID: id, Archetype: registry.TaskSpecialist, Visibility: registry.Private}, v); e != nil {
			t.Fatal(e)
		}
		if _, e := catalog.Install(ctx, owner, id, registry.InstallOptions{}); e != nil {
			t.Fatal(e)
		}
	}
	publish(reviewerAgent, registry.Version{SystemPrompt: "Review one section."})
	publish(parentAgent, registry.Version{SystemPrompt: "Assign reviewers.", ToolPolicy: registry.ToolPolicy{AlwaysLoadedTools: []string{"read_report", "spawn_swarm"}}, HandoffAgentIDs: []string{reviewerAgent}})
	modelServer := httptest.NewServer(http.HandlerFunc(waterfallModel))
	t.Cleanup(modelServer.Close)
	model, err := openai.New(providers.Endpoint{Protocol: "openai-chat", BaseURL: modelServer.URL + "/v1", Model: "traced-model", MaxConcurrency: 4, Timeout: 5 * time.Second}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	received := make(chan trace.SpanContext, 16)
	hook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var e wire.Event
		if json.NewDecoder(r.Body).Decode(&e) != nil || r.Header.Get("X-Lamp-Signature-256") == "" || r.Header.Get("Baggage") != "" {
			t.Error("webhook must have a signed body and no baggage")
			w.WriteHeader(400)
			return
		}
		if e.Type == "run.completed" && e.AgentID == parentAgent {
			remote := propagation.TraceContext{}.Extract(r.Context(), propagation.HeaderCarrier(r.Header))
			received <- trace.SpanContextFromContext(remote)
		}
		w.WriteHeader(204)
	}))
	t.Cleanup(hook.Close)
	tenant := TenantAppConfig{ID: "trace", Name: "Trace fixture", APIKeyEnv: "KEY", Allowed: []string{parentAgent, reviewerAgent}, WebhookURL: hook.URL, SigningEnv: "SIGN"}
	secrets := map[string]string{"KEY": newUUID(), "SIGN": newUUID()}
	tool := startReportTool(t, owner)
	ledger := quota.NewMemory()
	// Each worker, Gateway and BFF uses its own server and transport. Only the
	// persistent primary, authorized tool, signing keys and quota ledger survive.
	start := func(id string) (string, *engine.DynamicHarness) {
		t.Helper()
		pool := openDB()
		pg := store.NewPostgres(pool)
		rt := &service{
			db: pool, config: Config{Storage: StorageConfig{Driver: "postgres"}, TenantApps: []TenantAppConfig{tenant}},
			roles: Roles{Harness: true}, repo: pg, runs: pg, agents: registry.NewPostgres(pool),
			workbenchHistory: pg, runtimeAuthority: keys[identity.Runtime],
		}
		if err := rt.initTenantApps(ctx, func(key string) string { return secrets[key] }); err != nil {
			t.Fatal(err)
		}
		cfg := engine.Config{
			Store: pg, Durable: pg, RuntimeID: id, Agents: rt.agents, AuthorizeAppAgent: rt.authorizeAppAgent,
			// Resumption in this test follows committed human and swarm decisions.
			// Keep expiry outside the test budget, even on a busy database host.
			LeaseTTL: 2 * time.Minute, LeaseHeartbeat: 10 * time.Second,
			Admission: store.NewPostgresAdmission(openDB()), Artifacts: artifacts.NewMemoryWithSessions(pg), Quota: ledger,
			Primary: engine.DefaultPrimaryProfile(), Worker: engine.DefaultWorkerProfile(), RunPollInterval: 15 * time.Millisecond,
			Tools: tool, ApprovalTools: []string{"read_report"},
			Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil },
		}
		rt.configureRunIdentity(&cfg)
		kernel, err := engine.New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		rt.kernel = kernel
		t.Cleanup(kernel.Close)
		ready := func() bool { return true }
		runtimeServer := httptest.NewServer(rt.handler(ready))
		t.Cleanup(runtimeServer.Close)
		brain, err := newBrainClient(runtimeServer.URL, "", keys[identity.Gateway])
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(brain.client.CloseIdleConnections)
		gw := &service{roles: Roles{Gateway: true}, brain: brain, access: &access{userAuthority: keys[identity.Gateway]}}
		gatewayServer := httptest.NewServer(gw.handler(ready))
		t.Cleanup(gatewayServer.Close)
		appServer, err := app.Open(ctx, app.Config{GatewayURL: gatewayServer.URL, ViewDir: t.TempDir()})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { appServer.Close() })
		bff := httptest.NewServer(appServer)
		t.Cleanup(bff.Close)
		return bff.URL + "/bff/v1", kernel
	}
	post := func(url string, body any, want int, origin trace.SpanContext) []byte {
		t.Helper()
		raw, e := json.Marshal(body)
		if e != nil {
			t.Fatal(e)
		}
		req, e := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(raw))
		if e != nil {
			t.Fatal(e)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Lamp-App-Key", secrets["KEY"])
		req.Header.Set("X-Lamp-User-ID", owner.UserID)
		req.Header.Set("X-Lamp-Actor-ID", "reviewer")
		req.Header.Set("Baggage", "note=private-baggage-76bd")
		if origin.IsValid() {
			propagation.TraceContext{}.Inject(trace.ContextWithSpanContext(ctx, origin), propagation.HeaderCarrier(req.Header))
		}
		res, e := http.DefaultClient.Do(req)
		if e != nil {
			t.Fatal(e)
		}
		defer res.Body.Close()
		data, e := io.ReadAll(res.Body)
		if e != nil || res.StatusCode != want {
			t.Fatalf("BFF status=%d, want=%d, read error=%v", res.StatusCode, want, e)
		}
		return data
	}
	first, workerA := start("worker-a")
	raw := post(first+"/agents/"+parentAgent+"/messages", map[string]any{"external_session_key": "review", "external_message_id": "m1", "upsert_session": true, "text": privateQuestion, "topology": "DIRECT"}, 202, trace.SpanContext{})
	var rec store.IngressReceipt
	if err = json.Unmarshal(raw, &rec); err != nil || rec.RunID == "" {
		t.Fatal("missing run receipt", err)
	}
	wait := func(want store.RunStatus) store.Run {
		t.Helper()
		for {
			r, err := repo.GetRun(ctx, owner, rec.RunID)
			if err != nil {
				t.Fatal(err)
			}
			if r.Status == want {
				return r
			}
			if r.Status != store.RunQueued && r.Status != store.RunRunning && r.Status != store.RunWaitingSubagents {
				t.Fatalf("want %s, got %s (%s)", want, r.Status, r.LastError)
			}
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
	paused := wait(store.RunWaitingApproval)
	workerA.Close()
	if paused.Interaction == nil || paused.Interaction.CallID != "read" || paused.LeaseOwner != "" {
		t.Fatal("missing human decision or unreleased lease")
	}
	var root trace.SpanContext
	for _, s := range obs.Recorder.Ended() {
		if s.Name() == "bff.request" && !s.Parent().IsValid() {
			root = s.SpanContext()
		}
	}
	if !root.IsValid() {
		t.Fatal("missing BFF root")
	}
	second, workerB := start("worker-b")
	post(second+"/runs/"+rec.RunID+"/hitl", store.InteractionDecision{InteractionID: paused.Interaction.InteractionID, CallID: "read", Decision: store.Approve}, 200, root)
	// The read introduces external content. This fixture has no intent verifier,
	// so delegating a review requires a distinct decision on the saved proposal.
	delegation := wait(store.RunWaitingApproval)
	decision := delegation.Interaction
	if decision == nil || decision.CallID != "reviews" || decision.RiskReason != api.IFCIntentReason ||
		decision.InteractionID == paused.Interaction.InteractionID || !delegation.TaintState.IsTainted {
		t.Fatal("missing independent IFC approval for the swarm")
	}
	post(second+"/runs/"+rec.RunID+"/hitl", store.InteractionDecision{InteractionID: decision.InteractionID, CallID: decision.CallID, Decision: store.Approve}, 200, root)
	done := wait(store.RunCompleted)
	workerB.Close()
	if done.LeaseEpoch <= paused.LeaseEpoch {
		t.Fatal("run did not transfer to the second worker")
	}
	// This fixture measures trace propagation. Keep the dispatcher's SQL
	// claim valid for the entire test budget, just like the run lease above.
	sender, err := outbox.New(outbox.Postgres{DB: db}, func(_ context.Context, id string) (string, []byte, bool, error) {
		return hook.URL, []byte(secrets["SIGN"]), id == "trace", nil
	}, nil, outbox.Config{Timeout: testBudget}, nil)
	if err != nil {
		t.Fatal(err)
	}
	n, e := sender.Once(ctx)
	if e != nil || n == 0 {
		t.Fatalf("outbox deliveries=%d err=%v", n, e)
	}
	select {
	case webhook := <-received:
		verifyWaterfall(t, obs.Recorder.Ended(), root, webhook, rec.RunID, secrets["KEY"])
	default:
		t.Fatal("missing final run.completed webhook")
	}
	verifyWaterfallMetrics(t, obs, n)
}

// Pauses create more leases and process starts, but the counters reflect
// just three terminal runs and one token receipt per provider request.
func verifyWaterfallMetrics(t *testing.T, obs *telemetry.Provider, deliveries int) {
	t.Helper()
	var data metricdata.ResourceMetrics
	if err := obs.Reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	got := map[string]int64{}
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			switch m.Name {
			case "lamp_gen_ai_ttft_ms":
				for _, sample := range m.Data.(metricdata.Histogram[float64]).DataPoints {
					got["first_tokens"] += int64(sample.Count)
				}
			case "lamp_gen_ai_tokens_total", "lamp_agent_runs_total", "lamp_outbox_deliveries_total":
				for _, sample := range m.Data.(metricdata.Sum[int64]).DataPoints {
					agent, _ := sample.Attributes.Value("agent_id")
					switch m.Name {
					case "lamp_gen_ai_tokens_total":
						kind, _ := sample.Attributes.Value("type")
						got[agent.AsString()+"/"+kind.AsString()] += sample.Value
					case "lamp_agent_runs_total":
						status, _ := sample.Attributes.Value("terminal_status")
						got[agent.AsString()+"/"+status.AsString()] += sample.Value
					case "lamp_outbox_deliveries_total":
						status, _ := sample.Attributes.Value("status")
						got[status.AsString()] += sample.Value
					}
				}
			}
		}
	}
	want := map[string]int64{"DELIVERED": int64(deliveries), "first_tokens": 5}
	for agent, calls := range map[string]int64{parentAgent: 3, reviewerAgent: 2} {
		want[agent+"/input"] = 30 * calls
		want[agent+"/cached_input"] = 17 * calls
		want[agent+"/output"] = 4 * calls
	}
	want[parentAgent+"/COMPLETED"], want[reviewerAgent+"/COMPLETED"] = 1, 2
	if !maps.Equal(got, want) {
		t.Fatalf("cross-plane counts %v, want %v", got, want)
	}
}

// A shared TraceID alone is insufficient. Every recorded span must be reachable
// from the BFF root, each child must descend from the dispatching tool, and
// fan-in must link to the precise child invocations that settled the barrier.
func verifyWaterfall(t *testing.T, spans []sdktrace.ReadOnlySpan, root, webhook trace.SpanContext, parentRun, appKey string) {
	t.Helper()
	graph := map[trace.SpanID]sdktrace.ReadOnlySpan{}
	names := map[string]int{}
	attrs := func(s sdktrace.ReadOnlySpan, key string) string {
		for _, attr := range s.Attributes() {
			if string(attr.Key) == key {
				return attr.Value.Emit()
			}
		}
		return ""
	}
	for _, s := range spans {
		if s.SpanContext().TraceID() != root.TraceID() {
			t.Fatalf("disconnected span %s (parent valid=%t)", s.Name(), s.Parent().IsValid())
		}
		graph[s.SpanContext().SpanID()] = s
		names[s.Name()]++
		recorded := fmt.Sprint(s.Name(), s.Attributes(), s.Events(), s.Status(), s.Links())
		for _, sensitive := range []string{"nia@example.invalid", "private-baggage-76bd", privateToolResult, appKey} {
			if strings.Contains(recorded, sensitive) {
				t.Fatalf("private content in span %s", s.Name())
			}
		}
	}
	for _, name := range []string{"bff.request", "gateway.request", "runtime.request", "invoke_agent " + parentAgent, "invoke_agent " + reviewerAgent, "plan", "lamp.agent.step", "execute_tool", "lamp.swarm.resume", "guestd.rpc", "outbox.deliver"} {
		if names[name] == 0 {
			t.Fatalf("missing %s, recorded %v", name, names)
		}
	}
	ancestor := func(s sdktrace.ReadOnlySpan, name string) sdktrace.ReadOnlySpan {
		t.Helper()
		for range len(graph) {
			s = graph[s.Parent().SpanID()]
			if s == nil {
				return nil
			}
			if s.Name() == name {
				return s
			}
		}
		t.Fatal("cyclic telemetry parents")
		return nil
	}
	var resume sdktrace.ReadOnlySpan
	children := map[trace.SpanID]string{}
	var initialParent trace.SpanID
	chats, claims := 0, 0
	for _, s := range spans {
		if s.SpanContext().SpanID() != root.SpanID() && ancestor(s, "bff.request") == nil {
			t.Fatalf("span %s has no BFF ancestor", s.Name())
		}
		if attrs(s, "gen_ai.operation.name") == "chat" {
			chats++
			if ancestor(s, "lamp.agent.step") == nil || attrs(s, "gen_ai.usage.input_tokens") != "30" || attrs(s, "lamp.usage.cached_input_tokens") != "17" {
				t.Fatalf("incomplete model parent or usage for %s", s.Name())
			}
			first := 0
			for _, event := range s.Events() {
				if event.Name == "gen_ai.first_token" && !event.Time.Before(s.StartTime()) && !event.Time.After(s.EndTime()) {
					first++
				}
			}
			if first != 1 {
				t.Fatalf("expected one timestamped first token per response, got %d", first)
			}
		}
		switch s.Name() {
		case "runtime.request":
			if ancestor(s, "gateway.request") == nil {
				t.Fatal("runtime did not receive Gateway context")
			}
		case "guestd.rpc":
			if ancestor(s, "execute_tool") == nil {
				t.Fatal("guest RPC outside approved tool span")
			}
		case "invoke_agent " + parentAgent, "invoke_agent " + reviewerAgent:
			run := attrs(s, "lamp.run_id")
			if s.Name() != "invoke_agent "+attrs(s, "gen_ai.agent.id") || attrs(s, "gen_ai.operation.name") != "invoke_agent" {
				t.Fatal("invocation name disagrees with the authorized agent")
			}
			if run == parentRun {
				claims++
				if !initialParent.IsValid() {
					initialParent = s.Parent().SpanID()
				}
				if s.Parent().SpanID() != initialParent || ancestor(s, "runtime.request") == nil {
					t.Fatal("claim lost original admission parent after a pause")
				}
			} else {
				if run == "" || ancestor(s, "execute_tool") == nil {
					t.Fatal("child has no dispatch parent")
				}
				if attrs(s, "lamp.security.tainted") != "true" {
					t.Fatal("child invocation did not inherit its parent's IFC state")
				}
				children[s.SpanContext().SpanID()] = run
			}
		case "lamp.swarm.resume":
			resume = s
		}
	}
	if chats != 5 || claims != 4 || len(children) != 2 || names["lamp.swarm.resume"] != 1 || names["guestd.rpc"] != 1 {
		t.Fatalf("chat=%d parent claims=%d child runs=%d spans=%v", chats, claims, len(children), names)
	}
	synthesis := ancestor(resume, "invoke_agent "+parentAgent)
	if synthesis == nil || attrs(synthesis, "lamp.run_id") != parentRun {
		t.Fatal("fan-in did not resume the original parent")
	}
	if attrs(synthesis, "lamp.security.tainted") != "true" {
		t.Fatal("fan-in lost the parent's IFC state")
	}
	for _, join := range []sdktrace.ReadOnlySpan{resume, synthesis} {
		distinct := map[string]bool{}
		for _, link := range join.Links() {
			id := children[link.SpanContext.SpanID()]
			if link.SpanContext.TraceID() != root.TraceID() || id == "" {
				t.Fatal("barrier references a non-member span")
			}
			distinct[id] = true
		}
		if len(distinct) != 2 || len(join.Links()) != 2 {
			t.Fatalf("%s is missing a unique link for each child", join.Name())
		}
	}
	delivered := graph[webhook.SpanID()]
	if !webhook.IsRemote() || webhook.TraceID() != root.TraceID() || delivered == nil || delivered.Name() != "outbox.deliver" || delivered.Parent().SpanID() != synthesis.SpanContext().SpanID() {
		t.Fatal("webhook traceparent does not identify delivery of the resumed parent receipt")
	}
}

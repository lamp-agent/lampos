package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/mcp"
	"github.com/lamp-agent/lampos/harness/memory"
	"github.com/lamp-agent/lampos/harness/quota"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/harness/swarm"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/providers/openai"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	collector "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"
)

const (
	phase27Parent = "phase27-coordinator"
	phase27Marker = "Atlas review"
	phase27Secret = "sk-test-1234567890abcdef1234567890abcdef"
)

// Exercise the JSON-RPC envelope produced by the real MCP session, with no
// HTTP trace headers or implicit Go context at the receiving end.
type phase27MCP struct{ received chan trace.SpanContext }

func (m phase27MCP) Close() error { return nil }
func (m phase27MCP) Exchange(_ context.Context, msg mcp.Message) (json.RawMessage, error) {
	switch msg.Method {
	case "initialize":
		return json.RawMessage(`{"protocolVersion":"` + mcp.Version + `","capabilities":{"tools":{}}}`), nil
	case "notifications/initialized":
		return nil, nil
	case "tools/list":
		return json.RawMessage(`{"tools":[{"name":"verify","description":"Verify review","inputSchema":{"type":"object","additionalProperties":false}}]}`), nil
	case "tools/call":
		var p struct {
			Name string                 `json:"name"`
			Meta propagation.MapCarrier `json:"_meta"`
		}
		if json.Unmarshal(msg.Params, &p) != nil || p.Name != "verify" || p.Meta.Get("baggage") != "" {
			return nil, api.ErrInvalid
		}
		remote := propagation.TraceContext{}.Extract(context.Background(), p.Meta)
		select {
		case m.received <- trace.SpanContextFromContext(remote):
		default:
			return nil, api.ErrConflict
		}
		return json.RawMessage(`{"content":[{"type":"text","text":"review-verified"}]}`), nil
	}
	return nil, api.ErrInvalid
}

func phase27Model(t *testing.T, workers []string, peersCommitted <-chan struct{}) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Messages []struct {
				Role    string
				Content json.RawMessage
				CallID  string `json:"tool_call_id"`
			}
		}
		if json.NewDecoder(r.Body).Decode(&req) != nil || len(req.Messages) == 0 {
			http.Error(w, "missing messages", 400)
			return
		}
		last := req.Messages[len(req.Messages)-1]
		has := func(marker string) bool { return bytes.Contains(last.Content, []byte(marker)) }
		finish := "stop"
		delta := map[string]any{}
		call := func(id, name string, args any) {
			finish = "tool_calls"
			raw, _ := json.Marshal(args)
			delta["tool_calls"] = []any{map[string]any{"index": 0, "id": id, "type": "function", "function": map[string]string{"name": name, "arguments": string(raw)}}}
		}
		switch {
		case last.Role == "user" && has(phase27Marker):
			tasks := swarm.Request{Policy: "ALL", TimeoutSec: 60}
			for _, id := range workers {
				tasks.Tasks = append(tasks.Tasks, swarm.Task{Key: id, Agent: id, Prompt: "Inspect " + id, MaxTokens: 10000})
			}
			call("reviews", "spawn_swarm", tasks)
		case last.Role == "user" && has("Inspect "):
			for i, id := range workers {
				if !has("Inspect " + id) {
					continue
				}
				if i == 1 {
					select {
					case <-peersCommitted:
					case <-r.Context().Done():
						return
					}
					select {
					case <-time.After(120 * time.Millisecond):
					case <-r.Context().Done():
						return
					}
				}
				delta["content"] = id + " checked"
			}
		case last.CallID == "reviews":
			for _, id := range workers {
				if !has(id + " checked") {
					t.Errorf("missing %s evidence in swarm result", id)
				}
			}
			call("verify", "mcp_proof__verify", struct{}{})
		case last.CallID == "verify" && has("review-verified"):
			delta["content"] = "Review complete."
		}
		if len(delta) == 0 {
			t.Errorf("unexpected model step, role %q, call %q", last.Role, last.CallID)
			http.Error(w, "unexpected step", 400)
			return
		}
		raw, _ := json.Marshal(delta)
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprintf(w, `data: {"model":"observed","choices":[{"index":0,"delta":%s,"finish_reason":%q}]}

data: {"choices":[],"usage":{"prompt_tokens":30,"completion_tokens":4,"total_tokens":34,"prompt_tokens_details":{"cached_tokens":16}}}

data: [DONE]

`, raw, finish)
	}
}

// Use the on-wire protobuf representation, including the OTLP batch path,
// instead of relying on the SDK's in-process recorder.
func phase27Collector(t *testing.T, ctx context.Context) func() []*tracepb.Span {
	t.Helper()
	var mu sync.Mutex
	var spans []*tracepb.Span
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		public, secret, ok := r.BasicAuth()
		if r.Method != "POST" || r.URL.Path != "/api/public/otel/v1/traces" || !ok || public != "pk-fixture" || secret != "fixture-secret" {
			t.Error("unexpected Langfuse endpoint or authentication")
			w.WriteHeader(400)
			return
		}
		var batch collector.ExportTraceServiceRequest
		raw, err := io.ReadAll(io.LimitReader(r.Body, 4<<20))
		if err != nil || proto.Unmarshal(raw, &batch) != nil {
			t.Error("invalid OTLP trace batch")
			w.WriteHeader(400)
			return
		}
		if bytes.Contains(raw, []byte(phase27Secret)) || bytes.Contains(raw, []byte("nia@example.invalid")) {
			t.Error("unredacted content in exported span")
		}
		mu.Lock()
		for _, resource := range batch.ResourceSpans {
			for _, scope := range resource.ScopeSpans {
				spans = append(spans, scope.Spans...)
			}
		}
		mu.Unlock()
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.WriteHeader(200)
	}))
	t.Cleanup(receiver.Close)
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "langfuse")
	t.Setenv("LAMP_LANGFUSE_HOST", receiver.URL)
	t.Setenv("LAMP_LANGFUSE_PUBLIC_KEY", "pk-fixture")
	t.Setenv("LAMP_LANGFUSE_SECRET_KEY", "fixture-secret")
	t.Setenv("LAMP_CONTENT_CAPTURE_MODE", "REDACTED_SAMPLED")
	t.Setenv("LAMP_CONTENT_SAMPLE_RATIO", "1")
	t.Setenv("OTEL_EXPORTER_OTLP_COMPRESSION", "")
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_COMPRESSION", "")
	obs, err := telemetry.Init(ctx, "lamp-phase27", telemetry.Config{})
	if err != nil {
		t.Fatal(err)
	}
	flush := func() {
		closeCtx, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if err := obs.Shutdown(closeCtx); err != nil {
			t.Error(err)
		}
	}
	t.Cleanup(flush)
	return func() []*tracepb.Span {
		flush()
		mu.Lock()
		defer mu.Unlock()
		return append([]*tracepb.Span(nil), spans...)
	}
}

func TestPhase27LangfuseSwarmWaterfall(t *testing.T) {
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN for the signed gateway-to-runtime trace test")
	}
	t.Setenv("LAMP_ENVELOPE_KEYS", `{"active":"fixture","keys":{"fixture":"AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8="}}`)
	dsn = agentFixturePostgres(t, dsn)
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	exported := phase27Collector(t, ctx)
	openDB := func() *sql.DB {
		t.Helper()
		db, err := sql.Open("postgres", dsn)
		if err != nil {
			t.Fatal("open isolated test pool")
		}
		t.Cleanup(func() { db.Close() })
		return db
	}
	db := openDB()
	repo := store.NewPostgres(db)
	owner := api.Scope{TenantID: "trace-test", UserID: "observer-user"}
	dot, _, err := repo.EnsureDot(ctx, owner)
	if err != nil {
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
	workers := []string{"worker-1", "worker-2", "worker-3"}
	for _, id := range workers {
		publish(id, registry.Version{SystemPrompt: "Review one section."})
	}
	publish(phase27Parent, registry.Version{SystemPrompt: "Assign reviewers.", HandoffAgentIDs: workers, MemoryPolicy: registry.GlobalAndAgent, ToolPolicy: registry.ToolPolicy{
		AlwaysLoadedTools: []string{"spawn_swarm", "search_memory"}, AllowedMCPServers: []string{"proof"},
	}})
	fact := harness.Memory{ID: newUUID(), Owner: owner, DotID: dot.ID, AgentID: phase27Parent, Scope: harness.AgentScoped, Fact: "Atlas review requires three reviewers."}
	if err = repo.Put(ctx, fact); err != nil {
		t.Fatal(err)
	}
	peer := phase27MCP{received: make(chan trace.SpanContext, 1)}
	tools, err := mcp.NewRegistry([]mcp.Server{{
		Name: "proof", Timeout: 5 * time.Second, ToolEffects: map[string]api.SideEffectClass{"verify": api.ReadOnly},
		Grants: []mcp.Grant{{TenantID: owner.TenantID, UserID: owner.UserID, Tools: []string{"verify"}}},
		Connect: func(_ context.Context, o api.Scope) (mcp.Transport, error) {
			if o != owner {
				return nil, api.ErrForbidden
			}
			return peer, nil
		},
	}})
	if err != nil {
		t.Fatal(err)
	}
	peersCommitted := make(chan struct{})
	endpoint := httptest.NewServer(phase27Model(t, workers, peersCommitted))
	t.Cleanup(endpoint.Close)
	model, err := openai.New(providers.Endpoint{Protocol: "openai-chat", BaseURL: endpoint.URL + "/v1", Model: "observed", MaxConcurrency: 6, Timeout: 12 * time.Second,
		Pricing: &providers.TokenPricing{Input: 1000000, Cached: 500000, Output: 2000000},
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	anchor := time.Now()
	keys, err := identity.NewDevelopmentAuthoritiesWithClock(func() time.Time { return anchor.Add(time.Since(anchor)) })
	if err != nil {
		t.Fatal(err)
	}
	rt := &service{db: db, config: Config{Storage: StorageConfig{Driver: "postgres"}}, roles: Roles{Harness: true}, repo: repo, runs: repo, agents: catalog, workbenchHistory: repo, runtimeAuthority: keys[identity.Runtime]}
	var logs bytes.Buffer
	cfg := engine.Config{
		Logger: slog.New(telemetry.NewLogHandler(&logs, nil)),
		Store:  repo, Durable: repo, Agents: catalog, RuntimeID: "phase27-runtime", LeaseTTL: 2 * time.Minute, LeaseHeartbeat: 10 * time.Second,
		Admission: store.NewPostgresAdmission(openDB()), Artifacts: artifacts.NewMemoryWithSessions(repo), Quota: quota.NewMemory(),
		Primary: engine.DefaultPrimaryProfile(), Worker: engine.DefaultWorkerProfile(), RunPollInterval: 15 * time.Millisecond, MaxWorkers: 6,
		Tools: tools, Memory: repo, TemporalMemory: memory.Postgres{DB: db},
		Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil },
	}
	rt.configureRunIdentity(&cfg)
	kernel, err := engine.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	rt.kernel = kernel
	stop := sync.OnceFunc(kernel.Close)
	t.Cleanup(stop)
	ready := func() bool { return true }
	runtimeServer := httptest.NewServer(rt.handler(ready))
	t.Cleanup(runtimeServer.Close)
	brain, err := newBrainClient(runtimeServer.URL, "", keys[identity.Gateway])
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(brain.client.CloseIdleConnections)
	token, other := newUUID(), newUUID()
	gw := &service{roles: Roles{Gateway: true}, brain: brain, config: Config{Storage: StorageConfig{Driver: "postgres"}, RuntimeURL: runtimeServer.URL},
		access: &access{keys: []credentials{
			{owner: owner, digest: sha256.Sum256([]byte(token))},
			{owner: api.Scope{TenantID: "other", UserID: owner.UserID}, digest: sha256.Sum256([]byte(other))},
		}, userAuthority: keys[identity.Gateway]}}
	server := httptest.NewServer(gw.handler(ready))
	t.Cleanup(server.Close)
	client := splitAgentClient{t, server.URL, token}
	rec := client.submit("/v1/agents/"+phase27Parent+"/messages", newUUID(), phase27Marker+" for nia@example.invalid "+phase27Secret, "")
	path := "/v1/agent-api/runs/" + rec.Run + "/trace-tree"
	released := false
	for {
		r, e := repo.GetRun(ctx, owner, rec.Run)
		if e != nil {
			t.Fatal(e)
		}
		if r.Status == store.RunCompleted {
			break
		}
		if r.Status != store.RunQueued && r.Status != store.RunRunning && r.Status != store.RunWaitingSubagents {
			t.Fatalf("coordinator status %s, code %q", r.Status, r.LastError)
		}
		if !released && r.Status == store.RunWaitingSubagents {
			// Use the live, authorized tree as a synchronization point. A fast
			// provider response alone doesn't guarantee a committed child.
			var live api.TraceTree
			client.request("GET", path, "", nil, &live, 200)
			finished := 0
			for _, n := range live.Nodes {
				if (n.AgentID == workers[0] || n.AgentID == workers[2]) && n.Status == string(store.RunCompleted) {
					finished++
				}
			}
			if finished == 2 {
				close(peersCommitted)
				released = true
			}
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
	if !released {
		t.Fatal("live trace tree never reported both fast workers")
	}
	var tree api.TraceTree
	client.request("GET", path, "", nil, &tree, 200)
	splitAgentClient{t, server.URL, other}.request("GET", path, "", nil, nil, 403, 404)
	stop()
	spans := exported()
	var remote trace.SpanContext
	select {
	case remote = <-peer.received:
	default:
		t.Fatal("no MCP call")
	}
	if !remote.IsValid() || !remote.IsRemote() {
		t.Fatal("no W3C trace parent in MCP metadata")
	}
	if tree.RootRunID != rec.Run || len(tree.Nodes) != 4 {
		t.Fatalf("unexpected tree root %q or size %d", tree.RootRunID, len(tree.Nodes))
	}
	nodes := map[string]api.TraceNode{}
	for _, node := range tree.Nodes {
		if node.Status != string(store.RunCompleted) || node.SessionID == "" || node.AgentVersion != 1 {
			t.Fatalf("unexpected final node: %+v", node)
		}
		nodes[node.AgentID] = node
	}
	root := nodes[phase27Parent]
	if root.RunID != rec.Run || root.SessionID != rec.Session || root.ParentRunID != "" || root.StragglerAgentID != workers[1] {
		t.Fatalf("wrong coordinator or final worker: %+v", root)
	}
	assertPhase27Barrier(t, ctx, db, root, len(workers))
	// Per response: 14 fresh inputs + 16 cached inputs at half price + 4
	// outputs at double price = 30 micros. Cached input is included exactly once.
	one := api.RunUsage{InputTokens: 30, CachedTokens: 16, OutputTokens: 4, CostMicros: 30}
	for _, id := range workers {
		n := nodes[id]
		if n.ParentRunID != rec.Run || n.AllocatedTokenBudget != 10000 || n.ReturnedSummaryChars != int64(len(id+" checked")) || n.SelfUsage != one || n.SubtreeUsage != one {
			t.Errorf("wrong worker evidence for %s: %+v", id, n)
		}
	}
	self := api.RunUsage{InputTokens: 90, CachedTokens: 48, OutputTokens: 12, CostMicros: 90, ToolCalls: 2}
	total := api.RunUsage{InputTokens: 180, CachedTokens: 96, OutputTokens: 24, CostMicros: 180, ToolCalls: 2, ChildRuns: 3}
	if root.SelfUsage != self || root.SubtreeUsage != total {
		t.Errorf("wrong coordinator usage: self=%+v subtree=%+v", root.SelfUsage, root.SubtreeUsage)
	}
	assertPhase27Export(t, spans, nodes, owner, remote, fact.ID)
	assertPhase27Logs(t, logs.Bytes(), nodes, remote.TraceID())
}

func assertPhase27Barrier(t *testing.T, ctx context.Context, db *sql.DB, root api.TraceNode, workerCount int) {
	t.Helper()
	rows, err := db.QueryContext(ctx, `SELECT g.created_at,g.joined_at,m.completion_order,m.target_agent_id,m.barrier_finished_at
	 FROM swarm_groups g JOIN swarm_members m ON m.swarm_group_id=g.id
	 WHERE g.parent_run_id=$1 ORDER BY m.completion_order`, root.RunID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var start, join, previous time.Time
	var members []store.SwarmMemberTiming
	var clockReversed bool
	for rows.Next() {
		var member store.SwarmMemberTiming
		if err := rows.Scan(&start, &join, &member.Order, &member.AgentID, &member.FinishedAt); err != nil {
			t.Fatal(err)
		}
		if member.Order != len(members)+1 {
			t.Fatalf("invalid committed completion order %d after %d members", member.Order, len(members))
		}
		if len(members) == 0 {
			previous = start
		}
		clockReversed = clockReversed || member.FinishedAt.Before(previous)
		previous = member.FinishedAt
		members = append(members, member)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if len(members) != workerCount || members[workerCount-1].AgentID != root.StragglerAgentID {
		t.Fatalf("wrong committed membership or final worker: %+v", members)
	}
	want := store.AnalyzeSwarm(start, join, members)
	if root.BarrierWaitMS != want.BarrierWaitMS || root.FastestMemberMS != want.FastestMemberMS || root.SlowestStragglerMS != want.SlowestStragglerMS {
		t.Fatalf("trace timing differs from committed barrier: got %+v, want %+v", root, want)
	}
	// Worker two waits a further 120 ms after both peers have committed.
	// A wall-clock reversal is observable in the serialized barrier receipts.
	if !clockReversed && !join.Before(previous) && (root.BarrierWaitMS < 120 || root.FastestMemberMS >= root.SlowestStragglerMS) {
		t.Fatalf("committed barrier lost the delayed worker's positive elapsed time: %+v", root)
	}
}

func assertPhase27Logs(t *testing.T, raw []byte, nodes map[string]api.TraceNode, id trace.TraceID) {
	t.Helper()
	if bytes.Contains(raw, []byte(phase27Secret)) || bytes.Contains(raw, []byte("nia@example.invalid")) {
		t.Fatal("unredacted user content in runtime logs")
	}
	started := map[string]bool{}
	for line := range bytes.Lines(raw) {
		var record struct {
			Msg     string `json:"msg"`
			Trace   string `json:"trace_id"`
			Agent   string `json:"agent_id"`
			Run     string `json:"run_id"`
			Session string `json:"session_id"`
		}
		if err := json.Unmarshal(line, &record); err != nil {
			t.Fatal(err)
		}
		n, ok := nodes[record.Agent]
		if !ok || record.Trace != id.String() || record.Run != n.RunID || record.Session != n.SessionID {
			t.Errorf("runtime log %q is disconnected from the authenticated trace tree", record.Msg)
		}
		if record.Msg == "agent invocation started" {
			started[record.Agent] = true
		}
	}
	if len(started) != len(nodes) {
		t.Errorf("correlated invocation logs for %d of %d agents", len(started), len(nodes))
	}
}

func assertPhase27Export(t *testing.T, spans []*tracepb.Span, nodes map[string]api.TraceNode, owner api.Scope, remote trace.SpanContext, factID string) {
	t.Helper()
	counts := map[string]int{}
	invoked := map[string]bool{}
	var captured, joined, stitched, rolledUp, recalled bool
	traceID, spanID := remote.TraceID(), remote.SpanID()
	for _, span := range spans {
		attrs := map[string]*commonpb.AnyValue{}
		for _, a := range span.Attributes {
			attrs[a.Key] = a.Value
		}
		if bytes.Equal(span.SpanId, spanID[:]) && bytes.Equal(span.TraceId, traceID[:]) {
			stitched = true
		}
		id := attrs["gen_ai.agent.id"].GetStringValue()
		operation := span.Name
		if strings.HasPrefix(span.Name, "invoke_agent") {
			if span.Name != "invoke_agent "+id || attrs["gen_ai.operation.name"].GetStringValue() != "invoke_agent" {
				t.Errorf("incorrect agent display name or operation for %q", id)
			}
			operation = "invoke_agent"
		}
		switch operation {
		case "invoke_agent", "retriever", "chat", "execute_tool", "lamp.swarm.resume":
		default:
			continue
		}
		counts[operation]++
		n, ok := nodes[id]
		if !ok || !bytes.Equal(span.TraceId, traceID[:]) {
			t.Errorf("%s agent %q disconnected from MCP trace", span.Name, id)
			continue
		}
		for k, want := range map[string]string{
			"langfuse.user.id": owner.UserID, "langfuse.session.id": n.SessionID,
			"langfuse.version": id + "@v1", "gen_ai.conversation.id": n.SessionID, "lamp.run_id": n.RunID,
		} {
			if attrs[k].GetStringValue() != want {
				t.Errorf("%s on %s lacks expected %s", span.Name, id, k)
			}
		}
		switch operation {
		case "invoke_agent":
			invoked[id] = true
			// Earlier leases can finish before all three children have reported.
			// At least one coordinator invocation must carry the final totals.
			if id == phase27Parent && attrs["lamp.subtree.cost_micros"].GetIntValue() == n.SubtreeUsage.CostMicros {
				rolledUp = true
				for prefix, usage := range map[string]api.RunUsage{"lamp.self.": n.SelfUsage, "lamp.subtree.": n.SubtreeUsage} {
					for key, want := range map[string]int64{
						"input_tokens": usage.InputTokens, "cached_tokens": usage.CachedTokens,
						"output_tokens": usage.OutputTokens, "tool_calls": usage.ToolCalls,
						"cost_micros": usage.CostMicros, "child_runs": usage.ChildRuns,
					} {
						if value := attrs[prefix+key]; value == nil || value.GetIntValue() != want {
							t.Errorf("coordinator invocation does not match trace tree for %s%s", prefix, key)
						}
					}
				}
			}
		case "chat":
			captured = captured || strings.Contains(attrs["gen_ai.input.messages"].GetStringValue(), phase27Marker)
		case "retriever":
			ids := attrs["lamp.memory.ids"].GetArrayValue().GetValues()
			scores := attrs["lamp.memory.rrf_scores"].GetArrayValue().GetValues()
			if id == phase27Parent && len(ids) == 1 && ids[0].GetStringValue() == factID && len(scores) == 1 && scores[0].GetDoubleValue() > 0 {
				recalled = true
			}
		case "lamp.swarm.resume":
			joined = id == phase27Parent && attrs["lamp.swarm.straggler_agent_id"].GetStringValue() == n.StragglerAgentID &&
				attrs["lamp.swarm.barrier_wait_ms"] != nil && attrs["lamp.swarm.fastest_member_ms"] != nil && attrs["lamp.swarm.slowest_straggler_ms"] != nil &&
				attrs["lamp.swarm.barrier_wait_ms"].GetIntValue() == n.BarrierWaitMS &&
				attrs["lamp.swarm.fastest_member_ms"].GetIntValue() == n.FastestMemberMS &&
				attrs["lamp.swarm.slowest_straggler_ms"].GetIntValue() == n.SlowestStragglerMS
		}
	}
	if !stitched || !captured || !joined || !rolledUp || !recalled || len(invoked) != 4 || counts["chat"] != 6 || counts["execute_tool"] < 1 {
		t.Fatalf("incomplete trace: stitched=%v captured=%v joined=%v rolledUp=%v recalled=%v invoked=%v spans=%v", stitched, captured, joined, rolledUp, recalled, invoked, counts)
	}
}

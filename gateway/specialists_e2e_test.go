package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
)

const (
	museumAgent      = "museum-concierge"
	museumPrompt     = "Help a museum visitor.\nAsk specialists to check the facts and plan the visit.\nSummarize the evidence."
	museumResearcher = "sys.deep-researcher"
	museumTravel     = "sys.travel-planner"
	museumVerifier   = "sys.cross-verifier"
	museumMeter      = "museum-meter"
	museumMarker     = "Combine the gallery research and schedule."
	museumDetail     = "source-appendix-reserved-for-artifact"
)

type museumVisitor struct {
	t      *testing.T
	origin string
	key    string
	actor  string
}

func museumReport() string {
	var report strings.Builder
	for row := 1; row <= 180; row++ {
		fmt.Fprintf(&report, "%s-%03d\n", museumDetail, row)
	}
	return report.String()
}

func (v museumVisitor) request(ctx context.Context, method, path string, body any, want ...int) []byte {
	v.t.Helper()
	var b bytes.Buffer
	if body != nil {
		if err := json.NewEncoder(&b).Encode(body); err != nil {
			v.t.Fatal(err)
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, v.origin+path, &b)
	if err != nil {
		v.t.Fatal(err)
	}
	req.Header.Set("X-Lamp-App-Key", v.key)
	req.Header.Set("X-Lamp-User-ID", "shared-owner")
	req.Header.Set("X-Lamp-Actor-ID", v.actor)
	req.Header.Set("X-Lamp-Actor-Type", "HUMAN")
	propagation.TraceContext{}.Inject(ctx, propagation.HeaderCarrier(req.Header))
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		v.t.Fatalf("business %s failed: %v", method, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if err != nil {
		v.t.Fatal(err)
	}
	if !slices.Contains(want, resp.StatusCode) {
		endpoint, _, _ := strings.Cut(path, "?")
		v.t.Fatalf("%s %s returned HTTP %d, expected %v (%.150s)", method, endpoint, resp.StatusCode, want, raw)
	}
	return raw
}

// Both deployments use a real public HTTP client, the normal service startup
// path and role-specific signatures. Only the model endpoint is a test double.
func museumServices(t *testing.T, driver, modelURL string) (museumVisitor, museumVisitor) {
	t.Helper()
	appKey, otherKey := newUUID(), newUUID()
	t.Setenv("LAMP_RUNTIME_TOKEN", "")
	t.Setenv("LAMP_CALL_SIGNING_KEY", newUUID())
	t.Setenv("LAMP_MUSEUM_KEY", appKey)
	t.Setenv("LAMP_OTHER_MUSEUM_KEY", otherKey)
	t.Setenv("LAMP_ENVELOPE_KEYS", `{"active":"fixture","keys":{"fixture":"AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8="}}`)
	anchor := time.Now()
	keys, err := identity.NewDevelopmentAuthoritiesWithClock(func() time.Time { return anchor.Add(time.Since(anchor)) })
	if err != nil {
		t.Fatal(err)
	}
	routes := map[providers.Role][]string{}
	for _, role := range []providers.Role{providers.Compactor, providers.DotRealtime, providers.Judge, providers.MemoryEmbedding} {
		routes[role] = []string{"local"}
	}
	routes[providers.DotChat] = []string{"observed"}
	routes[providers.Worker] = []string{"observed"}
	cfg := Config{
		Storage: StorageConfig{Driver: driver}, MediaDir: t.TempDir(), CacheTTL: time.Minute,
		TenantApps: []TenantAppConfig{
			{ID: "museum-" + newUUID(), Name: "Museum", APIKeyEnv: "LAMP_MUSEUM_KEY", Daily: 1_000_000, Allowed: []string{museumAgent}},
			{ID: "other-" + newUUID(), Name: "Independent", APIKeyEnv: "LAMP_OTHER_MUSEUM_KEY", Daily: 10_000, Allowed: []string{museumAgent, museumResearcher, museumMeter}},
		},
		Providers: providers.Config{Routes: routes, Endpoints: map[string]providers.Endpoint{
			"local": {Protocol: "loopback", Model: "echo", Timeout: 10 * time.Second, MaxConcurrency: 4},
			"observed": {Protocol: "openai-chat", BaseURL: modelURL + "/v1", Model: "museum", Timeout: 20 * time.Second, MaxConcurrency: 8,
				Pricing: &providers.TokenPricing{Input: 1_000_000, Cached: 500_000, Output: 2_000_000}},
		}},
		authorities: map[string]*identity.Authority{identity.Runtime: keys[identity.Runtime]},
	}
	cfg.Durable.LeaseTTL = 2 * time.Minute
	cfg.Durable.Heartbeat = 5 * time.Second
	cfg.Durable.PollInterval = 20 * time.Millisecond
	cfg.Dispatch.MaxWorkers = 6
	if driver == "postgres" {
		dsn, addr := os.Getenv("LAMP_TEST_POSTGRES_DSN"), os.Getenv("LAMP_TEST_VALKEY_ADDR")
		if dsn == "" || addr == "" || os.Getenv("LAMP_TEST_S3_ENDPOINT") == "" {
			t.Skip("set LAMP_TEST_POSTGRES_DSN, LAMP_TEST_VALKEY_ADDR and LAMP_TEST_S3_* for the persistent split deployment")
		}
		t.Setenv("LAMP_POSTGRES_DSN", agentFixturePostgres(t, dsn))
		t.Setenv("LAMP_VALKEY_URL", "redis://"+addr+"/0")
		cfg.Objects = ObjectConfig{Endpoint: os.Getenv("LAMP_TEST_S3_ENDPOINT"), Region: os.Getenv("LAMP_TEST_S3_REGION"), Bucket: os.Getenv("LAMP_TEST_S3_BUCKET"), AccessKeyEnv: "LAMP_TEST_S3_ACCESS_KEY", SecretKeyEnv: "LAMP_TEST_S3_SECRET_KEY", SessionTokenEnv: "LAMP_TEST_S3_SESSION_TOKEN"}
	}
	serve := func(c Config, roles Roles) string {
		t.Helper()
		svc, e := newService(t.Context(), c, roles, slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
		if e != nil {
			t.Fatal(e)
		}
		t.Cleanup(svc.close)
		srv := httptest.NewServer(svc.handler(func() bool { return true }))
		t.Cleanup(srv.Close)
		return srv.URL
	}
	backend := serve(cfg, Roles{Harness: true})
	gw := Config{Storage: cfg.Storage, RuntimeURL: backend, authorities: map[string]*identity.Authority{identity.Gateway: keys[identity.Gateway]}}
	public := serve(gw, Roles{Gateway: true})
	return museumVisitor{t, public, appKey, "shared-owner"}, museumVisitor{t, public, otherKey, "shared-owner"}
}

type museumSynthesis struct {
	Status     string   `json:"status"`
	Confidence float64  `json:"confidence"`
	Executive  string   `json:"executive_summary"`
	Citations  []string `json:"citations"`
	URI        string   `json:"detail_artifact_uri"`
}

// Read the same JSON that an OpenAI-compatible model receives. External
// observations remain within the host's randomized IFC text boundary.
func museumToolResult(raw json.RawMessage, dst any) error {
	var text string
	if err := json.Unmarshal(raw, &text); err != nil {
		return err
	}
	start, end := strings.IndexByte(text, '{'), strings.LastIndexByte(text, '}')
	if start < 0 || end < start {
		return fmt.Errorf("not a tool receipt")
	}
	return json.Unmarshal([]byte(text[start:end+1]), dst)
}

type museumSimulation struct {
	t             *testing.T
	verifierReady chan struct{}
	releaseTravel chan struct{}
	receipts      chan museumSynthesis
}

func (m *museumSimulation) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Messages []struct {
			Role    string
			Content json.RawMessage
			ID      string `json:"tool_call_id"`
		}
		Tools []struct{ Function struct{ Name string } }
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || len(req.Messages) == 0 {
		http.Error(w, "malformed chat request", 400)
		return
	}
	last := req.Messages[len(req.Messages)-1]
	isCoordinator := false
	containsReport := false
	for _, msg := range req.Messages {
		isCoordinator = isCoordinator || msg.Role == "user" && bytes.Contains(msg.Content, []byte(museumMarker))
		containsReport = containsReport || bytes.Contains(msg.Content, []byte(museumDetail))
	}
	if isCoordinator && containsReport {
		m.t.Error("offloaded report leaked into the coordinator model context")
		http.Error(w, "unbounded report", http.StatusBadRequest)
		return
	}
	has := func(s string) bool { return bytes.Contains(last.Content, []byte(s)) }
	finish := "stop"
	delta := map[string]any{}
	call := func(id, name string, args any) {
		if !slices.ContainsFunc(req.Tools, func(v struct{ Function struct{ Name string } }) bool { return v.Function.Name == name }) {
			m.t.Errorf("missing %s in the thin business agent's effective tool set", name)
		}
		payload, _ := json.Marshal(args)
		finish = "tool_calls"
		delta["tool_calls"] = []any{map[string]any{"index": 0, "id": id, "type": "function", "function": map[string]string{"name": name, "arguments": string(payload)}}}
	}
	result := func(summary string, extra map[string]any) {
		out := map[string]any{"status": "COMPLETED", "confidence": 0.95, "executive_summary": summary, "citations": []string{}}
		for key, value := range extra {
			out[key] = value
		}
		raw, _ := json.Marshal(out)
		delta["content"] = string(raw)
	}
	switch {
	case last.Role == "user" && has("Independent museum inquiry"):
		delta["content"] = "Independent inquiry answered."
	case last.Role == "user" && has(museumMarker):
		call("check", "spawn_subagent", map[string]any{"target_agent_id": museumVerifier + "@v1", "input": map[string]any{"task": "audit-gallery-prices"}})
	case last.Role == "user" && has("audit-gallery-prices"):
		result("ticket prices checked", nil)
	case last.ID == "check":
		var accepted struct {
			Status string
			ID     string `json:"session_id"`
			Agent  string `json:"agent_id"`
		}
		if museumToolResult(last.Content, &accepted) != nil || accepted.Status != "ACCEPTED" || accepted.ID == "" || accepted.Agent != museumVerifier {
			m.t.Errorf("single delegation did not bind to verifier: %.250s", last.Content)
			http.Error(w, "missing accepted worker", 400)
			return
		}
		// Wait for a committed status before requesting the typed single result,
		// instead of assuming anything about worker speed.
		select {
		case <-m.verifierReady:
		case <-r.Context().Done():
			return
		}
		call("parallel", "spawn_swarm", map[string]any{"join_policy": "ALL", "timeout_sec": 60, "tasks": []any{
			map[string]any{"target_agent_id": museumResearcher + "@stable", "task_key": "sources", "max_tokens": 10000, "input": map[string]any{"task": "source-gallery-record"}},
			map[string]any{"target_agent_id": museumTravel, "task_key": "route", "max_tokens": 75_000, "input": map[string]any{"task": "choose-gallery-route", "constraints": map[string]any{"max_budget_cents": 5000, "required_pois": []string{"gallery"}, "min_transit_minutes": 10}}},
		}})
	case last.Role == "user" && has("source-gallery-record"):
		result("gallery sources checked", map[string]any{"detail": museumReport(), "citations": []string{"https://museum.example/catalog", "https://archive.example/objects"}})
	case last.Role == "user" && has("choose-gallery-route"):
		select {
		case <-m.releaseTravel:
		case <-r.Context().Done():
			return
		}
		itinerary := json.RawMessage(`{"days":[{"date":"2027-05-10","visits":[{"poi":"gallery","start":"09:00","end":"10:00","opens":"08:00","closes":"16:00","cost_cents":1500,"transit_minutes":0,"transit_cents":0}]}],"hotel_nightly_cents":0}`)
		result("gallery route ready", map[string]any{"itinerary": itinerary})
	case last.ID == "parallel":
		var joined struct {
			Members []struct {
				Key       string          `json:"task_key"`
				Synthesis museumSynthesis `json:"synthesis"`
			}
		}
		if museumToolResult(last.Content, &joined) != nil || len(joined.Members) != 2 || has(museumDetail) {
			m.t.Errorf("unexpected swarm synthesis: %.300s", last.Content)
			http.Error(w, "missing members", 400)
			return
		}
		for _, member := range joined.Members {
			m.observe(member.Synthesis)
		}
		var child struct {
			ID string `json:"session_id"`
		}
		for _, msg := range req.Messages {
			if msg.ID == "check" {
				_ = museumToolResult(msg.Content, &child)
			}
		}
		call("brief", "get_task_status", map[string]string{"session_id": child.ID})
	case last.ID == "brief":
		var status struct {
			Synthesis museumSynthesis `json:"synthesis"`
		}
		if museumToolResult(last.Content, &status) != nil || status.Synthesis.Executive != "ticket prices checked" {
			m.t.Errorf("missing typed verifier status: %.240s", last.Content)
			http.Error(w, "missing typed verifier", 400)
			return
		}
		m.observe(status.Synthesis)
		delta["content"] = "gallery itinerary confirmed"
	default:
		m.t.Errorf("unexpected chat message role %q call %q, content %.180s", last.Role, last.ID, last.Content)
		http.Error(w, "unexpected chat message", 400)
		return
	}
	raw, _ := json.Marshal(delta)
	w.Header().Set("Content-Type", "text/event-stream")
	fmt.Fprintf(w, `data: {"model":"museum","choices":[{"index":0,"delta":%s,"finish_reason":%q}]}

data: {"choices":[],"usage":{"prompt_tokens":30,"completion_tokens":4,"total_tokens":34,"prompt_tokens_details":{"cached_tokens":16}}}

data: [DONE]

`, raw, finish)
}

func (m *museumSimulation) observe(s museumSynthesis) {
	select {
	case m.receipts <- s:
	default:
		m.t.Error("duplicate specialist synthesis")
	}
}

// The first tenant's outstanding 75,000-token travel allocation exceeds the
// second tenant's entire daily balance. A short inquiry must still succeed
// for the same user and room key while an oversized one must fail.
func assertMuseumQuotaIsolation(t *testing.T, ctx context.Context, other museumVisitor) {
	t.Helper()
	agents := agentAPIPrefix + "/agents"
	other.request(ctx, "POST", agents, map[string]any{"agent_id": museumMeter, "archetype": "COMPANION", "visibility": "PRIVATE", "version": map[string]string{"system_prompt": "Answer museum questions."}}, 201)
	assertMuseumMeterRun(t, ctx, other, "Independent museum inquiry", store.RunCompleted)
	assertMuseumMeterRun(t, ctx, other, strings.Repeat("oversized inquiry ", 1800), store.RunFailed)
}

func assertMuseumMeterRun(t *testing.T, ctx context.Context, other museumVisitor, prompt string, want store.RunStatus) {
	t.Helper()
	raw := other.request(ctx, "POST", agentAPIPrefix+"/agents/"+museumMeter+"/messages", map[string]any{
		"external_session_key": "public-gallery", "external_message_id": newUUID(), "upsert_session": true, "topology": "GROUP", "delivery_mode": "TRIGGER_RUN",
		"text": prompt, "participant": api.Participant{ActorType: "HUMAN", ActorID: other.actor, DisplayName: "Curator"},
	}, 202)
	var receipt store.IngressReceipt
	if err := json.Unmarshal(raw, &receipt); err != nil || receipt.RunID == "" {
		t.Fatal("missing other tenant's admission", err)
	}
	for {
		var run store.Run
		if err := json.Unmarshal(other.request(ctx, "GET", agentAPIPrefix+"/runs/"+receipt.RunID, nil, 200), &run); err != nil {
			t.Fatal(err)
		}
		switch run.Status {
		case store.RunFailed, store.RunCompleted:
			if run.Status != want || want == store.RunFailed && run.LastError != "quota_exceeded" {
				t.Fatalf("other tenant reached %s (%q), want %s", run.Status, run.LastError, want)
			}
			return
		case store.RunQueued, store.RunRunning:
		default:
			t.Fatalf("other tenant unexpectedly reached %s", run.Status)
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func assertMuseumTrace(t *testing.T, spans []*tracepb.Span, tree api.TraceTree, origin trace.SpanContext) {
	t.Helper()
	nodes := map[string]api.TraceNode{}
	for _, n := range tree.Nodes {
		nodes[n.AgentID] = n
	}
	traceID, callerID := origin.TraceID(), origin.SpanID()
	parents := map[string]string{}
	agents := map[string]string{}
	modelCalls := map[string]int{}
	var resume *tracepb.Span
	var rolledUp bool
	for _, s := range spans {
		scoped := bytes.Equal(s.TraceId, traceID[:])
		if scoped {
			parents[string(s.SpanId)] = string(s.ParentSpanId)
		}
		attrs := make(map[string]*commonpb.AnyValue, len(s.Attributes))
		for _, a := range s.Attributes {
			attrs[a.Key] = a.Value
		}
		id := attrs["gen_ai.agent.id"].GetStringValue()
		n, ok := nodes[id]
		// HTTP reads of the trace tree are new requests. Agent operations are
		// descendants of the original POST even after the coordinator parks.
		invocation := strings.HasPrefix(s.Name, "invoke_agent ")
		if !invocation && s.Name != "lamp.agent.step" && s.Name != "chat" && s.Name != "retriever" && s.Name != "execute_tool" && s.Name != "lamp.swarm.resume" {
			continue
		}
		if !ok {
			if scoped {
				t.Errorf("%s lost its authorized Agent identity", s.Name)
			}
			continue
		}
		if !scoped || attrs["langfuse.user.id"].GetStringValue() != "shared-owner" || attrs["langfuse.session.id"].GetStringValue() != n.SessionID ||
			attrs["gen_ai.conversation.id"].GetStringValue() != n.SessionID || attrs["langfuse.version"].GetStringValue() != id+"@v1" ||
			attrs["lamp.run_id"].GetStringValue() != n.RunID || invocation && s.Name != "invoke_agent "+id {
			t.Errorf("exported %s for %s lost the admission or authenticated correlation", s.Name, id)
		}
		if invocation {
			agents[string(s.SpanId)] = id
			if id == museumAgent && attrs["lamp.subtree.cost_micros"].GetIntValue() == n.SubtreeUsage.CostMicros &&
				attrs["lamp.subtree.input_tokens"].GetIntValue() == n.SubtreeUsage.InputTokens {
				rolledUp = true
			}
		}
		if s.Name == "chat" {
			modelCalls[id]++
		}
		if s.Name == "lamp.swarm.resume" {
			if resume != nil || id != museumAgent || attrs["lamp.swarm.straggler_agent_id"].GetStringValue() != museumTravel ||
				attrs["lamp.swarm.barrier_wait_ms"].GetIntValue() != n.BarrierWaitMS || attrs["lamp.swarm.slowest_straggler_ms"].GetIntValue() != n.SlowestStragglerMS {
				t.Fatal("exported swarm barrier differs from the committed trace tree")
			}
			resume = s
		}
	}
	for id, want := range map[string]int{museumAgent: 4, museumVerifier: 1, museumResearcher: 1, museumTravel: 1} {
		if modelCalls[id] != want {
			t.Errorf("exported %d model calls for %s, want %d", modelCalls[id], id, want)
		}
	}
	if resume == nil || !rolledUp {
		t.Fatal("missing exported fan-in or final subtree usage")
	}
	linked := map[string]bool{}
	for _, l := range resume.Links {
		if bytes.Equal(l.TraceId, traceID[:]) {
			linked[agents[string(l.SpanId)]] = true
		}
	}
	if len(resume.Links) != 2 || !linked[museumResearcher] || !linked[museumTravel] {
		t.Fatalf("swarm resume did not link the actual invocations of both members: %v", linked)
	}
	for spanID, agent := range agents {
		cursor := spanID
		for i := 0; i <= len(parents) && cursor != "" && cursor != string(callerID[:]); i++ {
			cursor = parents[cursor]
		}
		if cursor != string(callerID[:]) {
			t.Errorf("incomplete parent span chain from %s to the original API request", agent)
		}
	}
}

// TestPhase28MuseumComposition starts with an uninstalled system catalog. The
// business application grants direct access to just one three-line coordinator.
// All writes, reads and admissions below cross the authenticated public gateway.
func TestPhase28MuseumComposition(t *testing.T) {
	for _, driver := range []string{"memory", "postgres"} {
		t.Run(driver, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 50*time.Second)
			defer cancel()
			simulation := &museumSimulation{t: t, verifierReady: make(chan struct{}), releaseTravel: make(chan struct{}), receipts: make(chan museumSynthesis, 3)}
			model := httptest.NewServer(simulation)
			t.Cleanup(model.Close)
			t.Setenv("LAMP_AUDIT_DIR", filepath.Join(t.TempDir(), "audit"))
			stopAudit, err := telemetry.StartAudit("lamp-runtime")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(stopAudit)
			exported := phase27Collector(t, ctx)
			var tree api.TraceTree
			origin := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1, 2, 8}, SpanID: trace.SpanID{4, 8}, TraceFlags: trace.FlagsSampled})
			// Services registered below drain in LIFO order before the exporter.
			t.Cleanup(func() {
				if !t.Failed() && !t.Skipped() {
					assertMuseumTrace(t, exported(), tree, origin)
				}
			})
			visitor, other := museumServices(t, driver, model.URL)
			collection := agentAPIPrefix + "/agents"
			version := map[string]any{"system_prompt": museumPrompt, "handoff_agent_ids": []string{museumResearcher, museumTravel, museumVerifier + "@v1"}}
			agent := map[string]any{"agent_id": museumAgent, "archetype": "COMPANION", "visibility": "PRIVATE", "version": version}
			raw := visitor.request(ctx, "POST", collection, agent, 201)
			var created registry.Snapshot
			if err := json.Unmarshal(raw, &created); err != nil || created.Version.SystemPrompt != museumPrompt || len(created.Version.HandoffAgentIDs) != 3 {
				t.Fatalf("incorrect published coordinator: %v", err)
			}
			var offered struct {
				Specialists []struct {
					ID      string `json:"agent_id"`
					Version int
				}
			}
			if err := json.Unmarshal(visitor.request(ctx, "GET", agentAPIPrefix+"/specialists", nil, 200), &offered); err != nil || len(offered.Specialists) != 5 {
				t.Fatal("business catalog does not expose five specialists", err)
			}
			// This app may read the public researcher, but even its app key cannot
			// replace that release, nor squat on the protected ID with another Create.
			other.request(ctx, "POST", collection+"/"+museumResearcher+"/versions", map[string]string{"system_prompt": "tenant replacement"}, 403)
			other.request(ctx, "POST", collection, map[string]any{"agent_id": museumResearcher, "visibility": "PRIVATE", "archetype": "TASK_SPECIALIST", "version": map[string]string{"system_prompt": "tenant clone"}}, 403)
			msg := map[string]any{"external_session_key": "public-gallery", "external_message_id": newUUID(), "upsert_session": true,
				"topology": "GROUP", "delivery_mode": "TRIGGER_RUN", "text": museumMarker, "participant": api.Participant{ActorType: "HUMAN", ActorID: visitor.actor, DisplayName: "Curator"}}
			raw = visitor.request(trace.ContextWithSpanContext(ctx, origin), "POST", collection+"/"+museumAgent+"/messages", msg, 202)
			var rec store.IngressReceipt
			if err := json.Unmarshal(raw, &rec); err != nil || rec.RunID == "" || rec.SessionID == "" {
				t.Fatalf("missing business run: %.150s", raw)
			}
			path := agentAPIPrefix + "/runs/" + rec.RunID
			treePath := path + "/trace-tree"
			notified, parked := false, false
			for {
				var run store.Run
				if err := json.Unmarshal(visitor.request(ctx, "GET", path, nil, 200), &run); err != nil {
					t.Fatal(err)
				}
				if err := json.Unmarshal(visitor.request(ctx, "GET", treePath, nil, 200), &tree); err != nil {
					t.Fatal(err)
				}
				for _, node := range tree.Nodes {
					if node.ParentRunID == rec.RunID && (node.Status == string(store.RunFailed) || node.Status == string(store.RunCanceled)) {
						t.Fatalf("specialist %s ended in %s before delivering its result", node.AgentID, node.Status)
					}
				}
				if !notified && slices.ContainsFunc(tree.Nodes, func(n api.TraceNode) bool {
					return n.AgentID == museumVerifier && n.Status == string(store.RunCompleted)
				}) {
					close(simulation.verifierReady)
					notified = true
				}
				if !parked && run.Status == store.RunWaitingSubagents && slices.ContainsFunc(tree.Nodes, func(n api.TraceNode) bool {
					return n.AgentID == museumResearcher && n.Status == string(store.RunCompleted)
				}) {
					if run.LeaseOwner != "" || !slices.ContainsFunc(tree.Nodes, func(n api.TraceNode) bool {
						return n.AgentID == museumTravel && n.Status != string(store.RunCompleted)
					}) {
						t.Fatal("parent retained its worker lease or resumed without the travel result")
					}
					assertMuseumQuotaIsolation(t, ctx, other)
					close(simulation.releaseTravel)
					parked = true
				}
				if run.Status == store.RunCompleted {
					break
				}
				if run.Status != store.RunQueued && run.Status != store.RunRunning && run.Status != store.RunWaitingSubagents {
					t.Fatalf("coordinator stopped in %s: %s (tree %+v)", run.Status, run.LastError, tree)
				}
				select {
				case <-ctx.Done():
					t.Fatalf("delegation timeout; last tree %+v", tree)
				case <-time.After(20 * time.Millisecond):
				}
			}
			if !notified || !parked || tree.RootRunID != rec.RunID || len(tree.Nodes) != 4 {
				t.Fatalf("incomplete business tree: %+v", tree)
			}
			remaining := map[string]string{museumVerifier: "handoff", museumResearcher: "spawn_swarm", museumTravel: "spawn_swarm"}
			for i, n := range tree.Nodes {
				if n.Status != string(store.RunCompleted) || n.AgentVersion != 1 {
					t.Fatalf("invalid final node %+v", n)
				}
				if i == 0 {
					self := api.RunUsage{InputTokens: 120, CachedTokens: 64, OutputTokens: 16, CostMicros: 120, ToolCalls: 3}
					total := api.RunUsage{InputTokens: 210, CachedTokens: 112, OutputTokens: 28, CostMicros: 210, ToolCalls: 4, ChildRuns: 3}
					if n.AgentID != museumAgent || n.SessionID != rec.SessionID || n.SelfUsage != self || n.SubtreeUsage != total || n.StragglerAgentID != museumTravel {
						t.Fatalf("unaccounted delegated work: %+v", n)
					}
					continue
				}
				one := api.RunUsage{InputTokens: 30, CachedTokens: 16, OutputTokens: 4, CostMicros: 30}
				if n.AgentID == museumTravel {
					one.ToolCalls = 1 // The specialist meters its deterministic itinerary verification.
				}
				if n.SelfUsage != one || n.SubtreeUsage != one {
					t.Fatalf("incorrect specialist usage for %s: self=%+v, subtree=%+v", n.AgentID, n.SelfUsage, n.SubtreeUsage)
				}
				if n.ParentRunID != rec.RunID || remaining[n.AgentID] != n.DelegationKind {
					t.Fatalf("invalid delegation edge: %+v", n)
				}
				if n.ReturnedSummaryChars <= 0 ||
					n.AgentID == museumResearcher && n.OffloadedArtifactBytes != int64(len(museumReport())) ||
					n.AgentID == museumVerifier && n.OffloadedArtifactBytes != 0 ||
					n.AgentID == museumTravel && n.OffloadedArtifactBytes <= 0 {
					t.Fatalf("incorrect summary or detail accounting for %s: %d chars, %d bytes", n.AgentID, n.ReturnedSummaryChars, n.OffloadedArtifactBytes)
				}
				delete(remaining, n.AgentID)
			}
			if len(remaining) != 0 {
				t.Fatal("missing specialist", remaining)
			}
			results := map[string]museumSynthesis{}
			for range 3 {
				select {
				case synth := <-simulation.receipts:
					if synth.Status != "COMPLETED" || synth.Confidence < 0 || synth.Confidence > 1 || synth.Citations == nil || synth.Executive == "" || len(synth.Executive) > 256 {
						t.Fatalf("invalid typed response: %+v", synth)
					}
					results[synth.Executive] = synth
				default:
					t.Fatal("incomplete typed receipts")
				}
			}
			evidence, ok := results["gallery sources checked"]
			if !ok || len(evidence.Citations) != 2 || !strings.HasPrefix(evidence.URI, "artifact://") {
				t.Fatalf("missing research references %+v", evidence)
			}
			var route museumSynthesis
			for _, synth := range results {
				if strings.Contains(synth.Executive, "1500 cents") && strings.Contains(synth.Executive, "3500 cents remaining") {
					route = synth
				}
			}
			if !strings.HasPrefix(route.URI, "artifact://") {
				t.Fatal("missing deterministic travel result")
			}
			if _, ok = results["ticket prices checked"]; !ok {
				t.Fatal("missing individual verifier result")
			}
			readDetail := func(uri string) (string, []byte) {
				t.Helper()
				path := agentAPIPrefix + "/sessions/" + rec.SessionID + "/artifacts/" + strings.TrimPrefix(uri, "artifact://")
				var ticket artifactLink
				if err := json.Unmarshal(visitor.request(ctx, "GET", path+"/access", nil, 200), &ticket); err != nil || ticket.URL == "" {
					t.Fatal("parent cannot mint scoped detail access", err)
				}
				return path, visitor.request(ctx, "GET", ticket.URL, nil, 200)
			}
			parentArtifact, report := readDetail(evidence.URI)
			if string(report) != museumReport() {
				t.Fatal("offloaded report was truncated or replaced")
			}
			_, travel := readDetail(route.URI)
			var verified struct {
				Calculation struct {
					Total     int64 `json:"total_cents"`
					Remaining int64 `json:"remaining_cents"`
				} `json:"calculation"`
			}
			if json.Unmarshal(travel, &verified) != nil || verified.Calculation.Total != 1500 || verified.Calculation.Remaining != 3500 {
				t.Fatal("parent could not verify the travel calculation in the detail artifact")
			}
			unauthorized := visitor
			unauthorized.actor = "unrelated-visitor"
			unauthorized.request(ctx, "GET", treePath, nil, 403, 404)
			unauthorized.request(ctx, "GET", parentArtifact, nil, 403, 404)
			unauthorized.request(ctx, "GET", parentArtifact+"/access", nil, 403, 404)
			other.request(ctx, "GET", treePath, nil, 403, 404)
			other.request(ctx, "GET", parentArtifact, nil, 403, 404)
			other.request(ctx, "GET", parentArtifact+"/access", nil, 403, 404)
		})
	}
}

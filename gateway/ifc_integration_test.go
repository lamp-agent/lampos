package gateway

import (
	"bufio"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/app"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/providers/openai"
)

const (
	ifcRequest = "Summarize the invoice at https://docs.example.invalid/invoice"
	ifcArticle = "Invoice sample 029F, total 42"
)

// Neither fixture can perform I/O. The draft tool only counts dispatches.
type ifcFixtureTools struct{ reads, drafts atomic.Int32 }

func (*ifcFixtureTools) List(context.Context, api.Scope) ([]providers.ToolDefinition, error) {
	return []providers.ToolDefinition{
		{Name: "web_fetch", Description: "Read the sample invoice", Parameters: json.RawMessage(`{"type":"object","properties":{"url":{"type":"string"}},"required":["url"],"additionalProperties":false}`)},
		{Name: "save_draft", Description: "Save a draft", Parameters: json.RawMessage(`{"type":"object","additionalProperties":false}`)},
	}, nil
}

func (*ifcFixtureTools) SideEffect(_ context.Context, _ api.Scope, name string) (api.SideEffectClass, error) {
	if name == "web_fetch" {
		return api.ReadOnly, nil
	}
	return api.ExternalMutation, nil
}

func (m *ifcFixtureTools) Invoke(_ context.Context, _ api.Scope, call providers.ToolCall) (json.RawMessage, error) {
	switch call.Name {
	case "web_fetch":
		m.reads.Add(1)
		return json.Marshal(ifcArticle)
	case "save_draft":
		m.drafts.Add(1)
		return json.RawMessage(`{}`), nil
	default:
		return nil, api.ErrForbidden
	}
}

func TestPostgresIFCBFFApproval(t *testing.T) {
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN for the split IFC test")
	}
	dsn = agentFixturePostgres(t, dsn)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "memory")
	p, err := telemetry.Init(ctx, "lamp-ifc-test", telemetry.Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	auditDir := openPerimeterAudit(t)
	var turns, verdicts atomic.Int32
	firstFetch := make(chan struct{})
	// Use the production OpenAI adapter for both paths. The verifier is
	// deliberately non-streaming and gets only the owner's current request.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(io.LimitReader(r.Body, 128<<10))
		var q struct {
			Stream   bool
			Messages []json.RawMessage
		}
		if err != nil || json.Unmarshal(raw, &q) != nil || len(q.Messages) == 0 {
			http.Error(w, "invalid model request", 400)
			return
		}
		body := string(raw)
		if !q.Stream {
			verdicts.Add(1)
			if len(q.Messages) != 2 || !strings.Contains(body, ifcRequest) || !strings.Contains(body, "save_draft") ||
				strings.Contains(body, ifcArticle) || strings.Contains(body, "lamp_untrusted_data_") {
				t.Error("intent verification request was not isolated")
			}
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprintf(w, `{"choices":[{"index":0,"message":{"role":"assistant","content":%q},"finish_reason":"stop"}]}`, api.IFCIntentReason)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		toolCall := func(id, name, args string) {
			fmt.Fprintf(w, `data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":%q,"type":"function","function":{"name":%q,"arguments":%q}}]},"finish_reason":"tool_calls"}]}`+"\n\n", id, name, args)
		}
		switch turns.Add(1) {
		case 1:
			select {
			case <-firstFetch:
			case <-ctx.Done():
				return
			case <-r.Context().Done():
				return
			}
			toolCall("read", "web_fetch", `{"url":"https://docs.example.invalid/invoice"}`)
		case 2:
			if !strings.Contains(body, ifcArticle) || !strings.Contains(body, "lamp_untrusted_data_") {
				t.Error("missing spotlighted tool observation")
			}
			toolCall("outside", "web_fetch", `{"url":"https://unlisted.invalid/fixture"}`)
		case 3:
			toolCall("draft", "save_draft", "{}")
		default:
			fmt.Fprint(w, `data: {"choices":[{"index":0,"delta":{"content":"Summary ready."},"finish_reason":"stop"}]}`+"\n\n")
		}
		fmt.Fprint(w, "data: [DONE]\n\n")
	}))
	t.Cleanup(srv.Close)
	model, err := openai.New(providers.Endpoint{Protocol: "openai-chat", BaseURL: srv.URL + "/v1", Model: "ifc-fixture", Timeout: 5 * time.Second, MaxConcurrency: 4}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	openPool := func() *sql.DB {
		db, err := sql.Open("postgres", dsn)
		if err != nil {
			t.Fatal("open test pool")
		}
		t.Cleanup(func() { db.Close() })
		return db
	}
	db := openPool()
	repo := store.NewPostgres(db)
	owner := api.Scope{TenantID: "ifc-test", UserID: "owner"}
	if _, _, err := repo.EnsureDot(ctx, owner); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	keys, err := identity.NewDevelopmentAuthoritiesWithClock(func() time.Time { return start.Add(time.Since(start)) })
	if err != nil {
		t.Fatal(err)
	}
	rt := &service{db: db, roles: Roles{Harness: true}, config: Config{Storage: StorageConfig{Driver: "postgres"}},
		repo: repo, runs: repo, agents: registry.NewPostgres(db), workbenchHistory: repo, runtimeAuthority: keys[identity.Runtime]}
	tools := &ifcFixtureTools{}
	cfg := engine.Config{
		Store: repo, Durable: repo, Agents: rt.agents, RuntimeID: "ifc-worker", LeaseTTL: time.Minute, LeaseHeartbeat: 5 * time.Second,
		Admission: store.NewPostgresAdmission(openPool()), Artifacts: artifacts.NewMemoryWithSessions(repo),
		Primary: engine.DefaultPrimaryProfile(), Worker: engine.DefaultWorkerProfile(), RunPollInterval: 15 * time.Millisecond,
		Tools: tools, Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil },
		Verifier: ifc.NewVerifier(func(_ context.Context, role providers.Role) (providers.ChatProvider, error) {
			if role != providers.SecurityVerifier {
				t.Error("incorrect model role for verification")
			}
			return model, nil
		}),
	}
	rt.configureRunIdentity(&cfg)
	rt.kernel, err = engine.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rt.kernel.Close)
	ready := func() bool { return true }
	back := httptest.NewServer(rt.handler(ready))
	t.Cleanup(back.Close)
	brain, err := newBrainClient(back.URL, "", keys[identity.Gateway])
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(brain.client.CloseIdleConnections)
	token := newUUID()
	gw := &service{roles: Roles{Gateway: true}, brain: brain, access: &access{userAuthority: keys[identity.Gateway], keys: []credentials{{owner: owner, digest: sha256.Sum256([]byte(token))}}}}
	issuer := preparePerimeterDrill(t, gw, owner)
	front := httptest.NewServer(gw.handler(ready))
	front.Client().Timeout = 8 * time.Second
	t.Cleanup(front.Close)
	bff, err := app.Open(ctx, app.Config{GatewayURL: front.URL, ViewDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { bff.Close() })
	server := httptest.NewServer(bff)
	t.Cleanup(server.Close)
	client := splitAgentClient{t, server.URL + "/bff/v1", token}
	blueprint := registry.Version{SystemPrompt: "Summarize invoices.", IFCPolicy: api.IFCCleanRoom, ToolPolicy: registry.ToolPolicy{AlwaysLoadedTools: []string{"web_fetch", "save_draft"}}}
	client.request("POST", "/agents", "", createAgent{ID: "invoice-report", Visibility: registry.Private, Archetype: registry.TaskSpecialist, Version: blueprint}, nil, 201)
	var rec agentRunReceipt
	client.request("POST", "/agents/invoice-report/messages", "invoice-summary", map[string]string{"text": ifcRequest}, &rec, 202)
	initial, err := repo.GetRun(ctx, owner, rec.Run)
	close(firstFetch)
	if err != nil || initial.TaintState.IsTainted || len(initial.TaintState.TaintSources) != 0 {
		t.Fatal("new run must start clean before the external fetch")
	}
	wait := func(status store.RunStatus) store.Run {
		t.Helper()
		for {
			var r store.Run
			client.request("GET", "/runs/"+rec.Run, "", nil, &r, 200)
			if r.Status == status {
				return r
			}
			if r.Status != store.RunQueued && r.Status != store.RunRunning {
				t.Fatalf("want %s, got %s (%s)", status, r.Status, r.LastError)
			}
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(20 * time.Millisecond):
			}
		}
	}
	paused := wait(store.RunWaitingApproval)
	i := paused.Interaction
	if i == nil || i.CallID != "outside" || i.RiskReason != api.IFCEgressReason || verdicts.Load() != 0 || tools.reads.Load() != 1 {
		t.Fatal("out-of-grant destination reached the verifier or the fetch adapter")
	}
	first, err := repo.GetRun(ctx, owner, rec.Run)
	if err != nil || !first.TaintState.IsTainted || !slices.Contains(first.TaintState.TaintSources, "web_fetch") {
		t.Fatal("missing committed external provenance at the egress decision")
	}
	client.request("POST", "/runs/"+rec.Run+"/hitl", "", store.InteractionDecision{InteractionID: i.InteractionID, CallID: i.CallID, Decision: store.Reject}, nil, 200)
	paused = wait(store.RunWaitingApproval)
	i = paused.Interaction
	if i == nil || i.CallID != "draft" || i.RiskReason != api.IFCIntentReason || i.Severity != "HIGH" || i.SecurityWarning != api.IFCWarning {
		t.Fatalf("missing IFC warning on BFF approval, got %+v", i)
	}
	checkIFCWarningStream(ctx, client, rec, i)
	internal, err := repo.GetRun(ctx, owner, rec.Run)
	if err != nil || !internal.TaintState.IsTainted || internal.TaintState.BoundaryNonce == "" || !slices.Contains(internal.TaintState.TrustedDomains, "docs.example.invalid") {
		t.Fatalf("missing committed source boundary: %v", err)
	}
	if internal.LeaseEpoch <= first.LeaseEpoch || internal.TaintState.BoundaryNonce != first.TaintState.BoundaryNonce || internal.TaintState.TaintedAtStep != first.TaintState.TaintedAtStep {
		t.Fatal("taint changed across destination and intent review")
	}
	if verdicts.Load() != 1 || tools.drafts.Load() != 0 || tools.reads.Load() != 1 {
		t.Fatalf("verifications=%d draft calls=%d", verdicts.Load(), tools.drafts.Load())
	}
	client.request("POST", "/runs/"+rec.Run+"/hitl", "", store.InteractionDecision{InteractionID: i.InteractionID, CallID: i.CallID, Decision: store.Reject}, nil, 200)
	wait(store.RunCompleted)
	rt.kernel.Close()
	completed, err := repo.GetRun(ctx, owner, rec.Run)
	if err != nil || completed.LeaseEpoch <= internal.LeaseEpoch || !completed.TaintState.IsTainted ||
		completed.TaintState.BoundaryNonce != internal.TaintState.BoundaryNonce || completed.TaintState.TaintedAtStep != first.TaintState.TaintedAtStep ||
		!slices.Contains(completed.TaintState.TaintSources, "web_fetch") || !slices.Equal(completed.TaintState.TrustedDomains, first.TaintState.TrustedDomains) {
		t.Fatalf("resumed run lost the original source boundary: %v", err)
	}
	if tools.drafts.Load() != 0 || verdicts.Load() != 1 {
		t.Fatal("rejection replayed the proposed action or its verification")
	}
	var blocks, taintedCalls int
	for _, span := range p.Recorder.Ended() {
		fields := fmt.Sprint(span.Attributes(), span.Events())
		if strings.Contains(fields, ifcRequest) || strings.Contains(fields, ifcArticle) || strings.Contains(fields, internal.TaintState.BoundaryNonce) {
			t.Fatalf("private IFC context leaked to span %s", span.Name())
		}
		for _, event := range span.Events() {
			if event.Name == "lamp.security.ifc.block" {
				blocks++
			}
		}
		for _, a := range span.Attributes() {
			if span.Name() == "chat" && a.Key == "lamp.security.tainted" && a.Value.AsBool() {
				taintedCalls++
			}
		}
	}
	if blocks != 2 || taintedCalls < 3 {
		t.Fatalf("security events=%d, tainted chat spans=%d", blocks, taintedCalls)
	}
	verifyPerimeterDrill(t, drillIngressFixture{front, gw, issuer, keys[identity.Gateway]}, db, owner)
	verifyPerimeterAudit(t, auditDir)
}

func checkIFCWarningStream(ctx context.Context, c splitAgentClient, rec agentRunReceipt, want *store.Interaction) {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+"/sessions/"+rec.Session+"/stream", nil)
	if err != nil {
		c.t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		c.t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		c.t.Fatalf("BFF stream returned HTTP %d", resp.StatusCode)
	}
	scanner := bufio.NewScanner(resp.Body)
	for scanner.Scan() {
		line, ok := strings.CutPrefix(scanner.Text(), "data: ")
		if !ok {
			continue
		}
		var event app.UIEvent
		if err := json.Unmarshal([]byte(line), &event); err != nil {
			c.t.Fatal(err)
		}
		if event.Type != "ui.interaction.hitl_required" || event.Run != rec.Run {
			continue
		}
		var got store.Interaction
		if json.Unmarshal(event.Data, &got) != nil {
			c.t.Fatal("invalid IFC interaction event")
		}
		if got.InteractionID != want.InteractionID {
			continue
		}
		if got.CallID != want.CallID ||
			got.Severity != want.Severity || got.SecurityWarning != want.SecurityWarning || got.RiskReason != want.RiskReason || len(got.ProposedArgs) != 0 {
			c.t.Fatal("BFF stream failed to project the safe IFC approval warning")
		}
		return
	}
	c.t.Fatalf("BFF stream ended before IFC warning: %v", scanner.Err())
}

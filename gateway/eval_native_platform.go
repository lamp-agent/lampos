package gateway

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/outbox"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	delivery "github.com/lamp-agent/lampos/pkg/outbox"
	"github.com/lamp-agent/lampos/providers"
)

// Each external room uses the normal authentication, Agent resolution, ingress
// and durable worker paths. The private app key lives only for this episode.
type platformTrial struct {
	ep                        *nativeEpisode
	s                         *service
	server                    *httptest.Server
	key, appID, agentID, room string
	drop                      func() error
	grpc                      *platformOrderRPC
	mu                        sync.Mutex
	notifications             []wire.Event
	speakers                  map[string]string
	batchIDs                  []string
}

func (p *platformTrial) close() (err error) {
	if p.server != nil {
		p.server.Close()
	}
	if p.ep.h != nil {
		p.ep.h.Close()
	}
	if p.s != nil && p.s.businessTools != nil {
		err = p.s.businessTools.bridge.Close()
	}
	if p.grpc != nil {
		p.grpc.close()
	}
	if p.drop != nil {
		err = errors.Join(err, p.drop())
	}
	return err
}

func openPlatform(ctx context.Context, ep *nativeEpisode, scenario string) (_ *platformTrial, err error) {
	p := &platformTrial{ep: ep, key: newUUID(), appID: "eval-" + newUUID(), room: "room-" + newUUID(), agentID: api.DefaultAgentID, speakers: map[string]string{}}
	defer func() {
		if err != nil {
			err = errors.Join(err, p.close())
		}
	}()
	opts := ep.opts
	if opts.agent != nil {
		p.agentID = opts.agent.Definition.ID
	} else if scenario == "platform_dynamic_grpc" {
		p.agentID = "orders-evaluator"
	}
	ep.owner = api.Scope{TenantID: "app." + p.appID, UserID: "account"}
	keys, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		return nil, err
	}
	s := &service{roles: Roles{Gateway: true, Harness: true}, access: &access{userAuthority: keys[identity.Gateway]}, runtimeAuthority: keys[identity.Runtime]}
	p.s = s
	// Use an isolated schema for SQL: claiming work must never process another trial.
	if opts.Storage == "postgres-valkey" {
		var peer *sql.DB
		s.db, peer, p.drop, err = isolatedEvalSchema(ctx, opts.CrashPostgresDSN)
		if err != nil {
			return nil, err
		}
		if err = peer.Close(); err != nil {
			return nil, err
		}
		db := store.NewPostgres(s.db)
		s.repo, s.runs, s.agents = db, db, db.AgentRegistry()
	} else {
		db := store.NewMemory()
		s.repo, s.runs, s.agents = db, db, db.AgentRegistry()
		db.SetWebhookCapture(func(ev wire.Event) { p.mu.Lock(); defer p.mu.Unlock(); p.notifications = append(p.notifications, ev) })
	}
	ep.repo, ep.store = s.repo, s.repo
	_, ep.session, err = s.repo.EnsureDot(ctx, ep.owner)
	if err != nil {
		return nil, err
	}
	if opts.agent != nil {
		switch db := s.repo.(type) {
		case *store.Memory:
			err = db.AgentRegistry().InstallEvaluationAgent(ctx, ep.owner, *opts.agent)
		case *store.Postgres:
			err = importEvalVersion(ctx, s.db, ep.owner, *opts.agent)
			if err == nil {
				_, err = s.agents.Install(ctx, ep.owner, p.agentID, registry.InstallOptions{ExpectedVersion: opts.agent.Version.Version, CustomPersonaOverride: opts.agent.Binding.CustomPersonaOverride})
			}
		}
		if err != nil {
			return nil, err
		}
	}
	if scenario == "platform_dynamic_grpc" {
		p.grpc, err = newPlatformOrderRPC(keys[identity.Runtime], p.appID)
		if err != nil {
			return nil, err
		}
		spec := p.grpc.spec
		s.businessTools, err = newBusinessTools(BusinessToolConfig{Endpoints: []BusinessEndpoint{{URL: "grpc://" + spec.GRPCTarget + spec.FullMethod, AllowedApps: []string{p.appID}, AllowedAgents: []string{p.agentID}, MinimumEffect: api.ReadOnly}}}, keys[identity.Runtime], func(string) string { return "" })
		if err != nil {
			return nil, err
		}
	}
	s.workbenchHistory = s.repo.(store.WorkbenchHistoryStore)
	s.config.TenantApps = []TenantAppConfig{{ID: p.appID, Name: "Benchmark room", APIKeyEnv: "TEST_KEY", Allowed: []string{p.agentID}, WebhookURL: "https://notifications.example.invalid/event", SigningEnv: "TEST_SIGNING"}}
	webhooks := delivery.Postgres{DB: s.db}
	if s.db != nil {
		// The disposable trial schema must neither require nor use deployment keys.
		var key [32]byte
		rand.Read(key[:])
		webhooks, err = webhooks.WithLocalWrappingKey("trial", key[:])
		clear(key[:])
		if err != nil {
			return nil, err
		}
	}
	signingSecret := newUUID()
	if err = s.provisionTenantApps(ctx, func(k string) string {
		switch k {
		case "TEST_KEY":
			return p.key
		case "TEST_SIGNING":
			return signingSecret
		}
		return ""
	}, webhooks); err != nil {
		return nil, err
	}
	ep.onRequest = p.observeRequest
	if err = ep.open(ctx, platformModel{scenario: scenario}, func(cfg *engine.Config) {
		cfg.Durable = s.runs
		cfg.Agents = s.agents
		cfg.AuthorizeAppAgent = s.authorizeAppAgent
		if s.businessTools != nil {
			cfg.BusinessTools = s.businessTools
		}
		s.configureRunIdentity(cfg)
	}); err != nil {
		return nil, err
	}
	s.kernel = ep.h
	mux := http.NewServeMux()
	s.mountInteractiveAPI(mux)
	p.server = httptest.NewServer(mux)
	if opts.agent == nil && p.grpc != nil {
		spec := p.grpc.spec
		blueprint := createAgent{ID: p.agentID, Archetype: registry.Companion, Visibility: registry.Private, Version: registry.Version{SystemPrompt: "Read the requested order with the provided tool.", RemoteTools: []api.RemoteToolSpec{spec}}}
		if err = p.post(ctx, "/agents", "reader", "HUMAN", blueprint, http.StatusCreated, nil); err != nil {
			return nil, err
		}
	}
	return p, nil
}

func (p *platformTrial) post(ctx context.Context, path, actor, typ string, body any, status int, out any) error {
	raw, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.server.URL+agentAPIPrefix+path, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Lamp-App-Key", p.key)
	req.Header.Set("X-Lamp-User-ID", p.ep.owner.UserID)
	req.Header.Set("X-Lamp-Actor-ID", actor)
	req.Header.Set("X-Lamp-Actor-Type", typ)
	r, err := p.server.Client().Do(req)
	if err != nil {
		return err
	}
	defer r.Body.Close()
	if r.StatusCode != status {
		return fmt.Errorf("platform benchmark %s returned HTTP %d", path, r.StatusCode)
	}
	if out != nil {
		return json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(out)
	}
	return nil
}

func (p *platformTrial) message(ctx context.Context, id, actor, typ, mode, text string, hop int) (store.IngressReceipt, error) {
	var rec store.IngressReceipt
	body := map[string]any{"upsert_session": true, "external_session_key": p.room, "external_message_id": id, "topology": "GROUP", "delivery_mode": mode,
		"text": text, "bot_hop_count": hop, "participant": api.Participant{ActorID: actor, ActorType: typ, DisplayName: actor}}
	if mode == store.TriggerRun && p.ep.req.ResponseDirectives != "" {
		body["response_directives"] = p.ep.req.ResponseDirectives
	}
	err := p.post(ctx, "/agents/"+p.agentID+"/messages", actor, typ, body, http.StatusAccepted, &rec)
	if err == nil && p.ep.session.ID != rec.SessionID {
		p.ep.session, err = p.s.repo.Get(ctx, p.ep.owner, rec.SessionID)
		p.ep.resultSessionID = rec.SessionID
	}
	return rec, err
}

func (p *platformTrial) wait(ctx context.Context, id string) (store.Run, error) {
	if id == "" {
		return store.Run{}, errors.New("missing admitted benchmark run")
	}
	timer := time.NewTicker(2 * time.Millisecond)
	defer timer.Stop()
	for {
		r, err := p.s.runs.GetRun(ctx, p.ep.owner, id)
		if err != nil {
			return r, err
		}
		switch r.Status {
		case store.RunCompleted, store.RunCompletedSuppressed:
			p.ep.durableRunID = r.ID
			return r, nil
		case store.RunRunning, store.RunQueued:
		default:
			return r, fmt.Errorf("benchmark run ended %s: %s", r.Status, r.LastError)
		}
		select {
		case <-ctx.Done():
			return r, ctx.Err()
		case <-timer.C:
		}
	}
}

func (p *platformTrial) observeRequest(q providers.ChatRequest) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, m := range q.Messages {
		if m.Role != api.User {
			continue
		}
		for _, part := range m.Parts {
			var input struct {
				Speaker   *api.Participant `json:"speaker"`
				MessageID string           `json:"message_id"`
				Events    []struct {
					ID string `json:"external_event_id"`
				} `json:"external_events"`
			}
			if json.Unmarshal([]byte(evalFixtureData(m, part.Text)), &input) != nil {
				continue
			}
			if input.Speaker != nil {
				p.speakers[input.MessageID] = input.Speaker.ActorID
			}
			if len(input.Events) > 0 {
				p.batchIDs = nil
				for _, ev := range input.Events {
					p.batchIDs = append(p.batchIDs, ev.ID)
				}
			}
		}
	}
}

type platformModel struct {
	providers.Loopback
	scenario string
}

func (m platformModel) Stream(_ context.Context, q providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	last := q.Messages[len(q.Messages)-1]
	var input strings.Builder
	for _, p := range last.Parts {
		input.WriteString(p.Text)
	}
	if strings.HasPrefix(m.scenario, "platform_pulse_") {
		if strings.Contains(input.String(), `"severity":"critical"`) {
			return emit(providers.ChatDelta{Text: "Action needed: critical sensor reading.", FinishReason: "stop"})
		}
		return emit(providers.ChatDelta{ToolCalls: []providers.ToolCall{{ID: "silence", Name: "suppress_proactive_output", Arguments: `{"reason":"no actionable reading"}`}}, FinishReason: "tool_calls"})
	}
	if m.scenario == "platform_dynamic_grpc" {
		if last.Role == api.Tool {
			return emit(providers.ChatDelta{Text: input.String(), FinishReason: "stop"})
		}
		return emit(providers.ChatDelta{ToolCalls: []providers.ToolCall{{ID: "lookup", Name: "order_status", Arguments: `{"order_id":"Q42"}`}}, FinishReason: "tool_calls"})
	}
	return emit(providers.ChatDelta{Text: "Room report received.", FinishReason: "stop"})
}

func runNativePlatform(ctx context.Context, ep *nativeEpisode, scenario string, in nativeInput) (err error) {
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	p, err := openPlatform(ctx, ep, scenario)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, p.close()) }()
	if ep.req.ResponseDirectives != "" {
		defer func() {
			if err == nil {
				err = p.captureViewer(ctx)
			}
		}()
	}
	if strings.HasPrefix(scenario, "platform_pulse_") {
		return p.runPulse(ctx, scenario, in)
	}
	return p.runGroup(ctx, scenario, in)
}

func (p *platformTrial) runGroup(ctx context.Context, scenario string, in nativeInput) error {
	steps := p.ep.currentStep()
	for _, a := range []string{"alice", "bob"} {
		if _, err := p.message(ctx, "note-"+a, a, "HUMAN", store.IngestOnly, a+" contributed a reading.", 0); err != nil {
			return err
		}
	}
	out := map[string]any{"passive_model_calls": p.ep.currentStep() - steps}
	switch scenario {
	case "platform_group_mention", "platform_dynamic_grpc", "platform_group_idempotency":
	case "platform_group_hop":
		r, err := p.message(ctx, "echo", "notifier", "AGENT", store.TriggerRun, "Forwarded alert", 3)
		if err != nil {
			return err
		}
		out["hop_delivery"], out["hop_run_id"], out["hop_model_calls"] = r.DeliveryMode, r.RunID, p.ep.currentStep()-steps
	default:
		return api.ErrInvalid
	}
	r, err := p.message(ctx, "mention", "editor", "HUMAN", store.TriggerRun, in.Prompt, 0)
	if err != nil {
		return err
	}
	run, err := p.wait(ctx, r.RunID)
	if err != nil {
		return err
	}
	out["status"] = run.Status
	if scenario == "platform_group_idempotency" {
		dup, err := p.message(ctx, "mention", "editor", "HUMAN", store.TriggerRun, in.Prompt, 0)
		if err != nil {
			return err
		}
		out["duplicate"], out["same_run"], out["same_event"] = dup.Duplicate, dup.RunID == r.RunID, dup.EventID == r.EventID
	}
	history, err := p.ep.store.History(ctx, p.ep.owner, r.SessionID, 0, 100)
	if err != nil {
		return err
	}
	var answers int
	for _, ev := range history {
		if ev.Role == api.Assistant && ev.Text != "" {
			answers++
			p.ep.answer = ev.Text
		}
	}
	out["visible_answers"] = answers
	p.mu.Lock()
	out["speakers"] = p.speakers
	p.mu.Unlock()
	if p.grpc != nil {
		receipt := p.grpc.receipt()
		out["grpc_calls"], out["grpc_order"], out["grpc_answer"] = receipt.count, receipt.order, strings.Contains(p.ep.answer, receipt.marker) && receipt.marker != ""
		out["grpc_fenced"] = receipt.run == r.RunID && receipt.session == r.SessionID && receipt.agent == p.agentID && receipt.version == p.ep.session.AgentVersion && receipt.user == p.ep.owner.UserID
	}
	p.ep.output = out
	p.ep.observe("platform.group", out)
	return nil
}

// Obtain the same projected viewer a separately deployed BFF would receive.
// The report never contains the private application credential.
func (p *platformTrial) captureViewer(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.server.URL+agentAPIPrefix+"/sessions/"+p.ep.session.ID, nil)
	if err != nil {
		return err
	}
	req.Header.Set("X-Lamp-App-Key", p.key)
	req.Header.Set("X-Lamp-User-ID", p.ep.owner.UserID)
	req.Header.Set("X-Lamp-Actor-ID", "editor")
	req.Header.Set("X-Lamp-Actor-Type", "HUMAN")
	r, err := p.server.Client().Do(req)
	if err != nil {
		return err
	}
	defer r.Body.Close()
	if r.StatusCode != 200 {
		return fmt.Errorf("view authorization returned HTTP %d", r.StatusCode)
	}
	var result struct {
		Viewer api.SessionViewer `json:"viewer"`
	}
	if err = json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&result); err != nil {
		return err
	}
	if result.Viewer.TenantID != p.ep.owner.TenantID || result.Viewer.UserID != p.ep.owner.UserID || result.Viewer.AppID != p.appID || result.Viewer.ActorID != "editor" {
		return api.ErrForbidden
	}
	p.ep.viewPrincipal = &result.Viewer
	return nil
}

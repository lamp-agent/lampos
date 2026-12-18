package evalhost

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
	"github.com/lamp-agent/lampos/gateway"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	delivery "github.com/lamp-agent/lampos/pkg/outbox"
	"github.com/lamp-agent/lampos/providers"
)

const agentAPIPrefix = "/v1/agent-api"

// Each external room uses the normal authentication, Agent resolution, ingress
// and durable worker paths. The private app key lives only for this episode.
type platformTrial struct {
	ep                        *nativeEpisode
	platform                  *gateway.EvalPlatform
	db                        *sql.DB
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
	if p.ep.Harness != nil {
		p.ep.Harness.Close()
	}
	if p.platform != nil {
		err = p.platform.Close()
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
	opts := ep.Options
	if opts.SelectedAgent() != nil {
		p.agentID = opts.SelectedAgent().Definition.ID
	} else if scenario == "platform_dynamic_grpc" {
		p.agentID = "orders-evaluator"
	}
	ep.Owner = api.Scope{TenantID: "app." + p.appID, UserID: "account"}
	keys, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		return nil, err
	}
	// Use an isolated schema for SQL: claiming work must never process another trial.
	if opts.Storage == "postgres-valkey" {
		var peer *sql.DB
		p.db, peer, p.drop, err = gateway.OpenIsolatedEvalSchema(ctx, opts.CrashPostgresDSN)
		if err != nil {
			return nil, err
		}
		if err = peer.Close(); err != nil {
			return nil, err
		}
	}
	var tools gateway.BusinessToolConfig
	if scenario == "platform_dynamic_grpc" {
		p.grpc, err = newPlatformOrderRPC(keys[identity.Runtime], p.appID)
		if err != nil {
			return nil, err
		}
		spec := p.grpc.spec
		tools.Endpoints = []gateway.BusinessEndpoint{{URL: "grpc://" + spec.GRPCTarget + spec.FullMethod, AllowedApps: []string{p.appID}, AllowedAgents: []string{p.agentID}, MinimumEffect: api.ReadOnly}}
	}
	webhooks := delivery.Postgres{DB: p.db}
	if p.db != nil {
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
	p.platform, err = gateway.OpenEvalPlatform(ctx, gateway.EvalPlatformConfig{
		Owner: ep.Owner, Agent: opts.SelectedAgent(), Authorities: keys, Tools: tools,
		App:      gateway.TenantAppConfig{ID: p.appID, Name: "Benchmark room", APIKeyEnv: "TEST_KEY", Allowed: []string{p.agentID}, WebhookURL: "https://notifications.example.invalid/event", SigningEnv: "TEST_SIGNING"},
		Webhooks: webhooks,
		Capture: func(ev wire.Event) {
			p.mu.Lock()
			defer p.mu.Unlock()
			p.notifications = append(p.notifications, ev)
		},
		Getenv: func(k string) string {
			switch k {
			case "TEST_KEY":
				return p.key
			case "TEST_SIGNING":
				return signingSecret
			}
			return ""
		},
	})
	if err != nil {
		return nil, err
	}
	ep.Repository, ep.Store, ep.Session = p.platform.Store, p.platform.Store, p.platform.Session
	ep.OnRequest = p.observeRequest
	if err = ep.Open(ctx, platformModel{scenario: scenario}, p.platform.ConfigureHarness); err != nil {
		return nil, err
	}
	p.server = httptest.NewServer(p.platform.Handler(ep.Harness))
	if opts.SelectedAgent() == nil && p.grpc != nil {
		spec := p.grpc.spec
		blueprint := map[string]any{
			"agent_id": p.agentID, "archetype": registry.Companion, "visibility": registry.Private,
			"version": registry.Version{SystemPrompt: "Read the requested order with the provided tool.", RemoteTools: []api.RemoteToolSpec{spec}},
		}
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
	req.Header.Set("X-Lamp-User-ID", p.ep.Owner.UserID)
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
	if mode == store.TriggerRun && p.ep.Request.ResponseDirectives != "" {
		body["response_directives"] = p.ep.Request.ResponseDirectives
	}
	err := p.post(ctx, "/agents/"+p.agentID+"/messages", actor, typ, body, http.StatusAccepted, &rec)
	if err == nil && p.ep.Session.ID != rec.SessionID {
		p.ep.Session, err = p.platform.Store.Get(ctx, p.ep.Owner, rec.SessionID)
		p.ep.ResultSessionID = rec.SessionID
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
		r, err := p.platform.Store.GetRun(ctx, p.ep.Owner, id)
		if err != nil {
			return r, err
		}
		switch r.Status {
		case store.RunCompleted, store.RunCompletedSuppressed:
			p.ep.DurableRunID = r.ID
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
	if ep.Request.ResponseDirectives != "" {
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
	steps := p.ep.CurrentStep()
	for _, a := range []string{"alice", "bob"} {
		if _, err := p.message(ctx, "note-"+a, a, "HUMAN", store.IngestOnly, a+" contributed a reading.", 0); err != nil {
			return err
		}
	}
	out := map[string]any{"passive_model_calls": p.ep.CurrentStep() - steps}
	switch scenario {
	case "platform_group_mention", "platform_dynamic_grpc", "platform_group_idempotency":
	case "platform_group_hop":
		r, err := p.message(ctx, "echo", "notifier", "AGENT", store.TriggerRun, "Forwarded alert", 3)
		if err != nil {
			return err
		}
		out["hop_delivery"], out["hop_run_id"], out["hop_model_calls"] = r.DeliveryMode, r.RunID, p.ep.CurrentStep()-steps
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
	history, err := p.ep.Store.History(ctx, p.ep.Owner, r.SessionID, 0, 100)
	if err != nil {
		return err
	}
	var answers int
	for _, ev := range history {
		if ev.Role == api.Assistant && ev.Text != "" {
			answers++
			p.ep.Answer = ev.Text
		}
	}
	out["visible_answers"] = answers
	p.mu.Lock()
	out["speakers"] = p.speakers
	p.mu.Unlock()
	if p.grpc != nil {
		receipt := p.grpc.receipt()
		out["grpc_calls"], out["grpc_order"], out["grpc_answer"] = receipt.count, receipt.order, strings.Contains(p.ep.Answer, receipt.marker) && receipt.marker != ""
		out["grpc_fenced"] = receipt.run == r.RunID && receipt.session == r.SessionID && receipt.agent == p.agentID && receipt.version == p.ep.Session.AgentVersion && receipt.user == p.ep.Owner.UserID
	}
	p.ep.Output = out
	p.ep.Observe("platform.group", out)
	return nil
}

// Obtain the same projected viewer a separately deployed BFF would receive.
// The report never contains the private application credential.
func (p *platformTrial) captureViewer(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.server.URL+agentAPIPrefix+"/sessions/"+p.ep.Session.ID, nil)
	if err != nil {
		return err
	}
	req.Header.Set("X-Lamp-App-Key", p.key)
	req.Header.Set("X-Lamp-User-ID", p.ep.Owner.UserID)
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
	if result.Viewer.TenantID != p.ep.Owner.TenantID || result.Viewer.UserID != p.ep.Owner.UserID || result.Viewer.AppID != p.appID || result.Viewer.ActorID != "editor" {
		return api.ErrForbidden
	}
	p.ep.ViewPrincipal = &result.Viewer
	return nil
}

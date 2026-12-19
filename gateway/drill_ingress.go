package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/outbox"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/admission"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/outbox"
	"github.com/lamp-agent/lampos/pkg/resilience"
	"github.com/lamp-agent/lampos/pkg/resilience/chaos"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
	"github.com/redis/go-redis/v9"
)

// A drill host has no reference to the serving repository, configured model
// providers, remote tools, media volume, plugin registry, or runtime client.
type drillHost struct {
	webhooks      *outbox.Memory
	webhookWorker sync.WaitGroup
	kernel        *engine.DynamicHarness
	service       *service
	retire        context.CancelFunc
	end           context.Context
	timer         *time.Timer
	flights       sync.WaitGroup
	active        int
	calls         int
	expires       time.Time
}

type drillRouter struct {
	cache        *redis.Client
	sharedActive map[traffic.Compartment]*drillSlot
	end          context.Context
	stop         context.CancelFunc
	routes       *http.ServeMux
	reads        chan struct{}
	config       ResilienceConfig
	gate         *chaos.Gate
	ttl          time.Duration
	mu           sync.Mutex
	hosts        map[traffic.Compartment]*drillHost
	closed       bool
	workers      sync.WaitGroup
}

func newDrillRouter(cfg ResilienceConfig, getenv func(string) string, live ...*identity.Authority) (*drillRouter, error) {
	if _, err := cfg.shadowToolSink(); err != nil {
		return nil, err
	}
	verifier, err := identity.NewChaosVerifier([]byte(getenv("LAMP_DRILL_PUBLIC_JWKS")), live...)
	if err != nil {
		return nil, errors.New("chaos requires dedicated LAMP_DRILL_PUBLIC_JWKS verification keys")
	}
	gate, err := chaos.NewGate(true, verifier)
	if err != nil {
		return nil, err
	}
	ttl := cfg.DrillRetentionTTL
	if ttl == 0 {
		ttl = 15 * time.Minute
	}
	if ttl <= 0 || ttl > 24*time.Hour {
		return nil, errors.New("drill_retention_ttl must be positive and at most 24h")
	}
	d := &drillRouter{reads: make(chan struct{}, 32), config: cfg, gate: gate, ttl: ttl, hosts: make(map[traffic.Compartment]*drillHost)}
	d.end, d.stop = context.WithCancel(context.Background())
	d.sharedActive = make(map[traffic.Compartment]*drillSlot)
	d.routes = d.registerRoutes()
	return d, nil
}

func (s *service) drillIngress(next http.Handler) http.Handler {
	guarded := telemetry.Middleware("gateway.drill", http.HandlerFunc(s.admitDrill))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Header controls are accepted only at this boundary. Query parameters can
		// leak into proxy logs, redirects or browser history and never authorize.
		if resilience.MarkedQuery(r.URL) {
			denyDrill(w)
			return
		}
		if resilience.MarkedRequest(r.Header) {
			guarded.ServeHTTP(w, r.WithContext(telemetry.IsolateDrillIngress(r.Context())))
			return
		}
		if s.unmarkedSynthetic(r) {
			denyDrill(w)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// This negative filter also covers routes which use their own credentials
// (a preview hostname, pairing nonce, or device ticket). Unverified fields
// may deny their own request; they cannot admit a request or assign scope.
func (s *service) unmarkedSynthetic(r *http.Request) bool {
	for _, k := range []string{"X-Lamp-User-ID", "X-Lamp-Actor-ID", "X-Lamp-App-ID", "X-Lamp-Tenant-ID"} {
		for _, v := range r.Header.Values(k) {
			if traffic.Reserved(v) {
				return true
			}
		}
	}
	for _, v := range r.Header.Values("Authorization") {
		raw, ok := strings.CutPrefix(v, "Bearer ")
		if !ok || len(raw) > identity.MaxCredentialBytes {
			continue
		}
		if s.access != nil && len(s.access.keys) > 0 {
			sum := sha256.Sum256([]byte(raw))
			for _, key := range s.access.keys {
				if key.digest == sum && (traffic.Reserved(key.owner.TenantID) || traffic.Reserved(key.owner.UserID)) {
					return true
				}
			}
		}
		_, parts, ok := strings.Cut(raw, ".")
		if !ok {
			continue
		}
		body, _, ok := strings.Cut(parts, ".")
		if !ok {
			continue
		}
		data, err := base64.RawURLEncoding.DecodeString(body)
		if err != nil {
			continue
		}
		var c struct {
			Subject      string        `json:"sub"`
			AppID        string        `json:"app_id"`
			TenantID     string        `json:"tenant_id"`
			TrafficClass traffic.Class `json:"traffic_class"`
		}
		if json.Unmarshal(data, &c) == nil && (c.TrafficClass == traffic.DrillShadow || traffic.Reserved(c.Subject) || traffic.Reserved(c.AppID) || traffic.Reserved(c.TenantID)) {
			return true
		}
	}
	return false
}

// Identity, class and session routing are supplied by the verified credential
// and canonical URL; no field in a request body can restamp the operation.
func checkDrillBody(w http.ResponseWriter, r *http.Request, limit int64) bool {
	if r.Body == nil || r.ContentLength == 0 {
		return true
	}
	b, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
	if err != nil {
		rejectJSONBody(w, err)
		return false
	}
	var fields map[string]json.RawMessage
	if len(bytes.TrimSpace(b)) != 0 {
		if json.Unmarshal(b, &fields) != nil {
			fail(w, api.ErrInvalid)
			return false
		}
		for k := range fields {
			switch strings.ToLower(k) {
			case "tenant_id", "user_id", "app_id", "actor_id", "traffic_class", "drill_id", "session_id", "chaos_token":
				denyDrill(w)
				return false
			}
		}
	}
	r.Body = io.NopCloser(bytes.NewReader(b))
	return true
}

func rejectJSONBody(w http.ResponseWriter, err error) {
	var size *http.MaxBytesError
	status := http.StatusBadRequest
	if errors.As(err, &size) {
		status = http.StatusRequestEntityTooLarge
	}
	fail(w, fault.InvalidField("body", status, err))
}

func guardPublicJSON(mux *http.ServeMux, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ContentLength != 0 && r.Body != nil && strings.HasPrefix(r.URL.Path, "/v1/") {
			_, pattern := mux.Handler(r)
			limit := int64(1 << 20)
			switch pattern {
			case "", "POST " + agentAPIPrefix + "/attachments", "POST " + agentAPIPrefix + "/sessions/{session_id}/artifacts",
				"POST /v1/channels/telegram/{channel_id}/webhook", "POST /v1/channels/slack/{channel_id}/events",
				"POST /v1/channels/discord/{channel_id}/interactions", "POST /v1/channels/feishu/{channel_id}/events",
				"POST /v1/channels/whatsapp/{channel_id}/webhook", "POST /v1/channels/email/{channel_id}/inbound",
				"POST /v1/channels/replies/{app_id}":
				limit = 0 // File uploads and signed webhooks bound and validate their own bodies.
			case "POST /v1/media/upload", "POST /v1/me/dot/images":
				if strings.HasPrefix(strings.ToLower(r.Header.Get("Content-Type")), "multipart/") {
					limit = 0
				}
			case "POST /v1/eval/runs":
				limit = maxEvalImportBytes
			case "POST /v1/me/bootstrap", "POST /v1/auth/passwordless", "POST /v1/auth/refresh":
				limit = 4096
			}
			if limit > 0 {
				if err := resilience.CheckPublicJSON(w, r, limit); err != nil {
					if errors.Is(err, resilience.ErrChaosOnRealUserForbidden) {
						denyDrill(w)
					} else {
						rejectJSONBody(w, err)
					}
					return
				}
			}
		}
		next.ServeHTTP(w, r)
	})
}

func denyDrill(w http.ResponseWriter) {
	fault.WriteHTTP(w, fault.HTTP(http.StatusForbidden, "chaos_on_real_user_forbidden", resilience.ErrChaosOnRealUserForbidden))
}

func (s *service) admitDrill(w http.ResponseWriter, r *http.Request) {
	d := s.drills
	if d == nil || s.preview.OwnsHost(r.Host) || s.access == nil || len(r.Header.Values("Authorization")) != 1 || appHeaders(r) || len(r.Header.Values("X-Lamp-App-ID")) > 0 || len(r.Header.Values("X-Lamp-Tenant-ID")) > 0 {
		denyDrill(w)
		return
	}
	// No application registry lookup is allowed on this path: an untrusted marker
	// cannot even be used to probe a real tenant's application key.
	c, token, deadline, ok := s.drillCredential(r)
	if !ok {
		denyDrill(w)
		return
	}
	ctx, err := d.gate.Admit(r.Context(), c, token)
	if err != nil {
		denyDrill(w)
		return
	}
	tokenEnd, ok := chaos.VerifiedDeadline(ctx)
	if !ok {
		denyDrill(w)
		return
	}
	if deadline.IsZero() || tokenEnd.Before(deadline) {
		deadline = tokenEnd
	}
	ctx, stop := context.WithDeadline(ctx, deadline)
	defer stop()
	verifyCtx := ctx
	ctx = context.WithValue(ctx, drillRecheckKey{}, func() bool {
		current, raw, _, ok := s.drillCredential(r)
		if !ok || current != c {
			return false
		}
		_, e := d.gate.Admit(verifyCtx, current, raw)
		return e == nil
	})
	if path.Clean(r.URL.Path) != r.URL.Path || !validDrillQuery(r.URL.RawQuery) {
		denyDrill(w)
		return
	}
	if _, pattern := d.routes.Handler(r); pattern == "" {
		denyDrill(w)
		return
	}
	if r.Body != nil && r.ContentLength != 0 {
		select {
		case d.reads <- struct{}{}:
		default:
			fault.WriteHTTP(w, fault.Limit(time.Second, nil))
			return
		}
		ctrl := http.NewResponseController(w)
		readEnd := time.Now().Add(10 * time.Second)
		if deadline.Before(readEnd) {
			readEnd = deadline
		}
		armed := ctrl.SetReadDeadline(readEnd) == nil
		allowed := checkDrillBody(w, r, 32<<10)
		if armed {
			_ = ctrl.SetReadDeadline(time.Time{})
		}
		<-d.reads
		if !allowed {
			return
		}
	}
	d.routes.ServeHTTP(w, r.WithContext(context.WithValue(ctx, accessDeadlineKey{}, deadline)))
}

// A shadow request may supply a history cursor and page size. Ownership,
// credentials, sessions and run routing are never selected in the query.
func validDrillQuery(raw string) bool {
	q, err := url.ParseQuery(raw)
	if err != nil {
		return false
	}
	for name, values := range q {
		if len(values) != 1 || name != "limit" && name != "after_seq" {
			return false
		}
	}
	return true
}

type drillRecheckKey struct{}

func (s *service) drillCredential(r *http.Request) (traffic.Compartment, string, time.Time, bool) {
	owner, deadline, ok := s.access.personalCredential(r)
	var app string
	if ok && strings.HasPrefix(owner.TenantID, "app.") {
		// Only an operator-provisioned static business principal or an
		// authenticated application-service token can enter this compartment.
		raw, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		provisioned, exists := s.access.staticOwner(raw)
		if !exists || owner != provisioned {
			return traffic.Compartment{}, "", time.Time{}, false
		}
		app = strings.TrimPrefix(owner.TenantID, "app.")
	}
	if !ok && s.access.userAuthority != nil {
		raw, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		claims, err := s.access.userAuthority.VerifyAppService(raw)
		if err == nil && claims.ActorID == claims.Subject && claims.ActorType == "HUMAN" {
			owner = api.Scope{TenantID: claims.TenantID, UserID: claims.Subject}
			deadline = claims.VerifiedDeadline()
			app = claims.AppID
			ok = true
		}
	}
	if !ok {
		return traffic.Compartment{}, "", time.Time{}, false
	}
	c, token, err := resilience.InspectRequest(owner, app, r.Header)
	return c, token, deadline, err == nil && c.Class == traffic.DrillShadow
}

type drillDatabase interface {
	store.Repository
	store.RunStore
	store.WorkbenchHistoryStore
	store.DrillToolRecorder
	AgentRegistry() *registry.Memory
	SetWebhookCapture(func(wire.Event))
}

func newDrillHost(c traffic.Compartment, gate *chaos.Gate, ttl time.Duration, cfg ResilienceConfig, db drillDatabase) (*drillHost, error) {
	assets := artifacts.NewMemoryWithSessions(db)
	streams, err := admission.NewStreamGate(admission.StreamLimits{Process: 8, Tenant: 8, Owner: 4})
	if err != nil {
		return nil, err
	}
	model := providers.ShadowModelFaults(providers.Loopback{})
	sink, err := cfg.shadowToolSink()
	if err != nil {
		return nil, err
	}
	k, err := engine.New(engine.Config{Store: db, Memory: db, Agents: db.AgentRegistry(), Durable: db, RuntimeID: newUUID(), DrillChaos: gate, WorkerCompartment: c,
		ShadowTools: sink, DrillRecorder: db, Logger: slog.New(slog.DiscardHandler),
		AuthorizeAppAgent: func(ctx context.Context, o api.Scope, id string) error {
			current, err := traffic.ForRequest(ctx, o.TenantID, o.UserID)
			if err != nil || current != c || id != api.DefaultAgentID {
				return api.ErrUnauthorizedForAgent
			}
			return nil
		},
		Artifacts: assets, MaxWorkers: 2, QueueCapacity: 8, RunPollInterval: 20 * time.Millisecond,
		Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil },
	})
	if err != nil {
		return nil, err
	}
	s := &service{shadowOnly: true, roles: Roles{Harness: true}, repo: db, kernel: k, runs: db, workbenchHistory: db, agents: db.AgentRegistry(), streams: streams, artifacts: assets}
	ctx, cancel := context.WithCancel(context.Background())
	host := &drillHost{kernel: k, service: s, end: ctx, retire: cancel, expires: time.Now().Add(ttl)}
	// Shared repositories capture synthetic business receipts in the same
	// fenced checkpoint as the run transition, including after a takeover.
	if _, shared := db.(*drillWriter); c.AppID != "" && !shared {
		worker, err := traffic.WithContext(ctx, c)
		if err != nil {
			cancel()
			k.Close()
			return nil, err
		}
		host.webhooks = &outbox.Memory{}
		dispatcher, err := outbox.New(host.webhooks, func(context.Context, string) (string, []byte, bool, error) {
			return "", nil, false, api.ErrForbidden
		}, nil, outbox.Config{}, slog.New(slog.DiscardHandler))
		if err != nil {
			cancel()
			k.Close()
			return nil, err
		}
		db.SetWebhookCapture(host.enqueueWebhook)
		host.webhookWorker.Add(1)
		go func() { defer host.webhookWorker.Done(); dispatcher.Run(worker) }()
	}
	return host, nil
}

func (h *drillHost) enqueueWebhook(e wire.Event) {
	if e.TrafficClass == traffic.DrillShadow {
		h.webhooks.Enqueue("", e)
	}
}

func authorizeDrillAppAgent(ctx context.Context, owner api.Scope, agent string) error {
	c, ok := traffic.FromContext(ctx)
	if !ok || c.Class != traffic.DrillShadow || c.AppID == "" || c.TenantID != owner.TenantID || c.UserID != owner.UserID || agent != api.DefaultAgentID {
		return api.ErrUnauthorizedForAgent
	}
	return nil
}

// Scope business submission to the room's already verified synthetic owner.
// A drill's personal Dot session retains the ordinary personal turn path.
func (s *service) submitDrillMessage(w http.ResponseWriter, r *http.Request, owner api.Scope) {
	agent := r.PathValue("agent_id")
	c, _ := traffic.FromContext(r.Context())
	if session := r.PathValue("session_id"); session != "" {
		room, err := s.repo.Get(r.Context(), owner, session)
		if err != nil {
			denyDrill(w)
			return
		}
		if room.AppID == "" {
			s.interactiveHTTP(w, r, owner, "submit")
			return
		}
		if room.AppID != c.AppID {
			denyDrill(w)
			return
		}
		agent = room.AgentID
	}
	if err := authorizeDrillAppAgent(r.Context(), owner, agent); err != nil {
		denyDrill(w)
		return
	}
	p := appPrincipal{Policy: appPolicy{ID: c.AppID}, Owner: owner, Actor: c.UserID, ActorType: "HUMAN", AgentID: agent}
	s.interactiveHTTP(w, r.WithContext(context.WithValue(r.Context(), appContextKey{}, p)), owner, "submit")
}

type drillAction func(*service, http.ResponseWriter, *http.Request, api.Scope)

func (d *drillRouter) registerRoutes() *http.ServeMux {
	mux := http.NewServeMux()
	bind := func(pattern string, action drillAction) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) { d.serve(w, r, action) })
	}
	bind("POST /v1/me/bootstrap", (*service).bootstrap)
	bind("POST "+agentAPIPrefix+"/sessions/{session_id}/drill-sandbox/jobs", (*service).drillSandboxJob)
	bind("POST /v1/me/dot/messages", (*service).primaryTurn)
	bind("POST /v1/sessions/{session_id}/turns", (*service).sessionTurn)
	bind("GET /v1/sessions/{session_id}/history", (*service).history)
	// A signed synthetic application has no live tenant-app registry. Its
	// actor and sole Agent are derived from the verified compartment.
	bind("POST "+agentAPIPrefix+"/agents/{agent_id}/messages", (*service).submitDrillMessage)
	bind("POST "+agentAPIPrefix+"/sessions/{session_id}/messages", (*service).submitDrillMessage)
	for pattern, action := range map[string]string{
		"GET " + agentAPIPrefix + "/sessions/{session_id}/events": "history",
		"GET " + agentAPIPrefix + "/sessions/{session_id}":        "session",
		"GET " + agentAPIPrefix + "/runs/{run_id}":                "run",
	} {
		bind(pattern, func(s *service, w http.ResponseWriter, r *http.Request, o api.Scope) {
			s.interactiveHTTP(w, r, o, action)
		})
	}
	bind("GET "+agentAPIPrefix+"/sessions/{session_id}/stream", func(s *service, w http.ResponseWriter, r *http.Request, o api.Scope) {
		s.sessionEventStream(w, r, o, true)
	})
	return mux
}

func (d *drillRouter) serve(w http.ResponseWriter, r *http.Request, action drillAction) {
	c, ok := traffic.FromContext(r.Context())
	if !ok || c.Class != traffic.DrillShadow {
		denyDrill(w)
		return
	}
	if d.cache != nil {
		d.serveShared(w, r, c, action)
		return
	}
	d.mu.Lock()
	if _, valid := chaos.VerifiedDeadline(r.Context()); d.closed || !valid || r.Context().Err() != nil {
		d.mu.Unlock()
		denyDrill(w)
		return
	}
	h := d.hosts[c]
	if h == nil {
		if len(d.hosts) >= 16 {
			d.mu.Unlock()
			fault.WriteHTTP(w, fault.Limit(time.Second, nil))
			return
		}
		var err error
		h, err = newDrillHost(c, d.gate, d.ttl, d.config, store.NewMemory())
		if err != nil {
			d.mu.Unlock()
			fail(w, err)
			return
		}
		d.hosts[c] = h
		d.workers.Add(1)
		h.timer = time.AfterFunc(time.Until(h.expires), func() { d.expire(c, h) })
	}
	if !time.Now().Before(h.expires) || h.calls >= 256 || h.active >= 4 {
		d.mu.Unlock()
		fault.WriteHTTP(w, fault.Limit(time.Second, nil))
		return
	}
	h.active++
	h.calls++
	h.flights.Add(1)
	d.mu.Unlock()
	defer func() { d.mu.Lock(); h.active--; d.mu.Unlock(); h.flights.Done() }()
	ctx, cancel := context.WithDeadline(r.Context(), h.expires)
	defer cancel()
	stop := context.AfterFunc(h.end, cancel)
	defer stop()
	r = r.WithContext(ctx)
	owner := api.Scope{TenantID: c.TenantID, UserID: c.UserID}
	if id := r.PathValue("session_id"); id != "" {
		if _, err := h.service.repo.Get(ctx, owner, id); err != nil {
			denyDrill(w)
			return
		}
	}
	action(h.service, w, r, owner)
}

func (d *drillRouter) expire(c traffic.Compartment, h *drillHost) {
	defer d.workers.Done()
	d.mu.Lock()
	h.retire()
	// Hold the slot until all work has exited; once past its absolute expiry
	// no new waiter may be added. The scheduler is closed outside the lock.
	d.mu.Unlock()
	h.flights.Wait()
	h.kernel.Close()
	h.webhookWorker.Wait()
	d.mu.Lock()
	delete(d.hosts, c)
	d.mu.Unlock()
}

func (d *drillRouter) close() {
	d.mu.Lock()
	d.closed = true
	d.stop()
	for c, h := range d.hosts {
		if h.timer.Stop() {
			go d.expire(c, h)
		}
	}
	d.mu.Unlock()
	d.workers.Wait()
}

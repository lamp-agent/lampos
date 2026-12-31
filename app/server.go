// Package app implements the consumer presentation protocol over the public
// Agent HTTP API. It has no access to runtime service credentials or model APIs.
package app

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/sse"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/app/enrichers"
	"github.com/lamp-agent/lampos/pkg/admission"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/pgpool"
	"github.com/lamp-agent/lampos/pkg/plugin"
	"github.com/lamp-agent/lampos/pkg/resilience"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

const responseDirectives = `The client can display rich references when useful. Write ordinary Markdown and fenced code blocks with their language. Refer only to artifacts, tool calls and business entities already available in this conversation. For an existing co-editing canvas use <lamp-canvas id="CANVAS_ID" revision="REVISION_NUMBER" /> with the integer revision from its tool receipt. For an image, video or audio artifact use <lamp-media id="ARTIFACT_ID" kind="image|video|audio" caption="description" />. For a downloadable file use <lamp-file id="ARTIFACT_ID" format="pdf|csv|xlsx|zip" title="description" />. For a business item use <lamp-item-card id="ITEM_ID" />. For a business entity or structured tool result use <lamp-card type="entity-detail|tool_result" ref="ENTITY_OR_CALL_ID" title="description" />. Choose one kind or format, escape attribute values, and output the reference once. The client resolves the data; omit URLs, credentials and embedded payloads from the reference.`

type Config struct {
	// Lumi selects an ordinary creator-owned companion for this application.
	// It grants no permissions and does not replace a platform session.
	Lumi                                             LumiConfig
	GatewayURL, ViewDir, PostgresDSN, BusinessRPCURL string
	Client                                           *http.Client
	Business                                         enrichers.BusinessRPC
	// ResponseDirectives replaces the deployment's default presentation instructions.
	ResponseDirectives string
	// RegisterCards installs trusted application handlers before the server starts.
	RegisterCards func(*enrichers.Registry) error
	// Plugins is an unstarted registry owned and drained by this server.
	Plugins          *plugin.Registry
	CardDestinations []enrichers.Destination
	// VerifyPluginCaller enables the private inventory endpoint. It must verify
	// a gateway workload credential scoped to the application audience.
	VerifyPluginCaller func(raw string) error
}
type Server struct {
	streams    *admission.StreamGate
	base       *url.URL
	client     *http.Client
	store      *journal
	cards      *enrichers.Registry
	directives string
	routes     http.Handler
	entry      http.Handler
	mu         sync.Mutex
	watches    map[string]*watch
	working    sync.Map
}

// Prepare validates the application configuration before an exporter, journal,
// or listener is opened. The returned factory uses the validated deployment.
func Prepare(c Config) (func(context.Context) (*Server, error), error) {
	if err := c.Lumi.validate(); err != nil {
		return nil, err
	}
	streams, err := admission.ProcessStreams()
	if err != nil {
		return nil, err
	}
	directives := c.ResponseDirectives
	if directives == "" {
		directives = responseDirectives
	}
	if !api.ValidResponseDirectives(directives) {
		return nil, errors.New("invalid application response directives")
	}
	base, err := url.Parse(c.GatewayURL)
	if err != nil || base.Host == "" || base.Scheme != "http" && base.Scheme != "https" || base.User != nil || base.RawQuery != "" || base.Fragment != "" || base.Path != "" && base.Path != "/" {
		return nil, errors.New("invalid gateway origin")
	}
	client := &http.Client{}
	if c.Client != nil {
		*client = *c.Client
	}
	proxyTransport := client.Transport
	if client.Transport == nil {
		client.Transport = http.DefaultTransport
		if t, ok := http.DefaultTransport.(*http.Transport); ok {
			transport := t.Clone()
			transport.ResponseHeaderTimeout = 10 * time.Second
			client.Transport = transport
		}
	}
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	if c.BusinessRPCURL != "" {
		if c.Business != nil {
			return nil, errors.New("configure a single business resolver")
		}
		c.Business, err = enrichers.NewHTTPBusinessRPC(c.BusinessRPCURL, client)
		if err != nil {
			return nil, err
		}
	}
	destinations, err := configuredDestinations(c.CardDestinations)
	if err != nil {
		return nil, err
	}
	if c.PostgresDSN != "" {
		if err := pgpool.Validate(c.PostgresDSN, 16, os.Getenv); err != nil {
			return nil, err
		}
	}
	return (&deployment{config: c, streams: streams, base: base, client: *client, proxyTransport: proxyTransport, directives: directives, destinations: destinations}).open, nil
}

type deployment struct {
	config         Config
	streams        *admission.StreamGate
	base           *url.URL
	client         http.Client
	proxyTransport http.RoundTripper
	directives     string
	destinations   []enrichers.Destination
}

func Open(ctx context.Context, c Config) (*Server, error) {
	start, err := Prepare(c)
	if err != nil {
		return nil, err
	}
	return start(ctx)
}

func (d *deployment) open(ctx context.Context) (*Server, error) {
	c := d.config
	client := new(http.Client)
	*client = d.client
	// The business resolver holds a separate client, without internal propagation.
	client.Transport = telemetry.Transport(client.Transport)
	cards, err := enrichers.Open(ctx, strings.TrimRight(c.GatewayURL, "/"), client, c.Business, enrichers.Limits{}, enrichers.Options{Plugins: c.Plugins, RegisterCards: c.RegisterCards, Destinations: d.destinations})
	if err != nil {
		return nil, err
	}
	store, err := openJournal(ctx, c.ViewDir, c.PostgresDSN)
	if err != nil {
		_ = closeCards(cards)
		return nil, err
	}
	a := &Server{streams: d.streams, base: d.base, client: client, store: store, cards: cards, directives: d.directives, watches: map[string]*watch{}}
	proxy := &httputil.ReverseProxy{Rewrite: func(r *httputil.ProxyRequest) {
		r.SetURL(a.base)
		r.Out.URL.Path = upstreamPath(r.In.URL.Path)
		r.Out.URL.RawPath = ""
		// Retain the incoming host for the gateway's same-origin WebSocket check.
		r.Out.Host = r.In.Host
		r.Out.Header.Del("Accept-Encoding")
		r.Out.Header.Del(api.AuthorizationTTLHeader)
		r.Out.Header.Del("Traceparent")
		r.Out.Header.Del("Tracestate")
		r.Out.Header.Del("Baggage")
		if r.In.URL.Path == "/bff/v1/auth/passwordless" {
			// Ticket-free development login requires every hop to be local.
			// Preserve earlier hops as restrictions and append the actual peer.
			r.Out.Header["X-Forwarded-For"] = r.In.Header.Values("X-Forwarded-For")
			r.SetXForwarded()
			if r.Out.Header.Get("X-Forwarded-For") == "" {
				r.Out.Header.Set("X-Forwarded-For", "unknown")
			}
			for _, value := range r.In.Header.Values("X-Forwarded-Host") {
				r.Out.Header.Add("X-Forwarded-Host", value)
			}
			if forwarded := r.In.Header.Values("Forwarded"); len(forwarded) > 0 {
				r.Out.Header.Set("Forwarded", strings.Join(forwarded, ","))
			}
			if addresses := r.In.Header.Values("X-Real-IP"); len(addresses) > 0 {
				r.Out.Header.Set("X-Real-IP", strings.Join(addresses, ","))
			}
		}
	}, Transport: telemetry.Transport(d.proxyTransport), FlushInterval: -1, ModifyResponse: a.productResponse(c.Lumi), ErrorHandler: func(w http.ResponseWriter, _ *http.Request, err error) {
		// A login can expire after /me succeeds but before the companion
		// checks finish. Preserve 401 so the client can renew the same login.
		if errors.Is(err, errLumiAuthorizationExpired) {
			problem(w, http.StatusUnauthorized, "authorization_expired")
			return
		}
		problem(w, http.StatusBadGateway, "gateway_unavailable")
	}}
	routes := http.NewServeMux()
	if c.VerifyPluginCaller != nil {
		routes.HandleFunc("GET "+inventoryPath, a.pluginInventory(c.VerifyPluginCaller))
	}
	for _, path := range []string{
		"/auth/passwordless", "/auth/refresh", "/auth/token", "/me", "/me/agents", "/me/agents/{aid}/install",
		"/auth/oidc/providers", "/auth/oidc/{provider}/login", "/auth/oidc/{provider}/callback",
		"/agents", "/agents/{aid}", "/agents/{aid}/versions", "/agents/{aid}/sessions", "/agents/{aid}/messages",
		"/sessions/{sid}", "/sessions/{sid}/messages", "/sessions/{sid}/events", "/sessions/{sid}/runs",
		"/sessions/{sid}/steer", "/sessions/{sid}/queue", "/sessions/{sid}/queue/{item}", "/sessions/{sid}/queue/{item}/promote-to-steer",
		"/sessions/{sid}/artifacts", "/sessions/{sid}/artifacts/{id}", "/sessions/{sid}/artifacts/{id}/access", "/sessions/{sid}/artifacts/{id}/content",
		"/sessions/{sid}/artifacts/{id}/download",
		"/runs/{id}", "/runs/{id}/cancel", "/runs/{id}/respond", "/runs/{id}/hitl",
		"/media/upload", "/subsessions", "/system/Capabilities", "/eval/runs", "/eval/runs/{id}", "/eval/suites", "/eval/harvest",
		"/computer", "/computer/pause", "/computer/wake", "/computer/reset", "/me/computer/view", "/me/computer/takeover",
		"/me/computer/leases/{id}", "/me/computer/stream/{id}", "/realtime/calls", "/realtime/calls/{id}",
		"/realtime/calls/{id}/ws", "/realtime/calls/{id}/media",
	} {
		routes.HandleFunc("/bff/v1"+path, func(w http.ResponseWriter, r *http.Request) { a.serveRelay(proxy, w, r) })
	}
	routes.HandleFunc("GET /bff/v1/sessions/{sid}/view", a.view)
	// The OAuth provider redirects a browser without a bearer. Gateway
	// verifies the single-use state and proof cookie bound to the owner.
	routes.Handle("GET /bff/v1/connectors/{provider}/callback", proxy)
	routes.Handle("POST /bff/v1/sessions/{sid}/runs/{run}/previews/{preview}/open", proxy)
	// Call handoffs are personal. Never exchange an application key or
	// accept mixed credentials. Gateway verifies the subject of the bearer.
	for _, route := range []string{
		"POST /bff/v1/call-handoffs/preview", "POST /bff/v1/call-handoffs/confirm",
		"GET /bff/v1/runs/{run_id}/call-handoff",
	} {
		routes.HandleFunc(route, func(w http.ResponseWriter, r *http.Request) {
			if !hasBearer(r.Header) {
				problem(w, http.StatusUnauthorized, "owner_credentials_required")
				return
			}
			for _, name := range appCredentialHeaders {
				if len(r.Header.Values(name)) != 0 {
					problem(w, http.StatusUnauthorized, "owner_credentials_required")
					return
				}
			}
			proxy.ServeHTTP(w, r)
		})
	}
	ownerProxy := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !hasBearer(r.Header) && len(r.Header.Values("X-Lamp-App-Key")) != 1 {
			problem(w, http.StatusUnauthorized, "owner_credentials_required")
			return
		}
		if r.URL.Path == "/bff/v1/mission-control/stream" {
			a.proxyMissionStream(proxy, w, r)
			return
		}
		proxy.ServeHTTP(w, r)
	})
	for _, route := range []string{
		"GET /bff/v1/skills", "POST /bff/v1/skills/import",
		"GET /bff/v1/plugins", "POST /bff/v1/plugins/install", "DELETE /bff/v1/plugins/{id}",
		"GET /bff/v1/mcp/catalog", "POST /bff/v1/mcp/catalog/{server_id}/install", "DELETE /bff/v1/mcp/catalog/{server_id}/install",
		"GET /bff/v1/agents/{aid}/interop", "PUT /bff/v1/agents/{aid}/interop", "GET /bff/v1/agents/{aid}/interop/card",
		"GET /bff/v1/agents/{aid}/evolution/campaigns", "POST /bff/v1/agents/{aid}/evolution/trigger",
		"GET /bff/v1/developer/apps", "POST /bff/v1/developer/apps",
		"POST /bff/v1/developer/apps/{app_id}/rotate", "DELETE /bff/v1/developer/apps/{app_id}",
		"GET /bff/v1/agents/{aid}/eval-suites", "POST /bff/v1/agents/{aid}/eval-suites",
		"GET /bff/v1/agents/{aid}/eval-suites/{version}",
		"GET /bff/v1/agents/{aid}/eval-jobs", "POST /bff/v1/agents/{aid}/eval-jobs",
		"GET /bff/v1/agents/{aid}/eval-jobs/{job_id}", "DELETE /bff/v1/agents/{aid}/eval-jobs/{job_id}",
		"GET /bff/v1/agents/{aid}/evolution/browser-workflows",
		"GET /bff/v1/agents/{aid}/evolution/policy", "PUT /bff/v1/agents/{aid}/evolution/policy",
		"POST /bff/v1/agents/{aid}/evolution/{campaign_id}/approve", "POST /bff/v1/agents/{aid}/evolution/{campaign_id}/reject", "POST /bff/v1/agents/{aid}/evolution/{campaign_id}/rollback",
		"POST /bff/v1/agents/{aid}/evolution/{campaign_id}/start-trial",
		"POST /bff/v1/runs/{id}/feedback",
		"GET /bff/v1/canvases/{cid}", "PUT /bff/v1/canvases/{cid}", "GET /bff/v1/canvases/{cid}/revisions",
		"GET /bff/v1/runs/{run_id}/trace-tree",
		"GET /bff/v1/specialists", "GET /bff/v1/mission-control", "GET /bff/v1/mission-control/stream",
		"POST /bff/v1/sessions/{sid}/prewarm",
		"GET /bff/v1/sessions/{sid}/checkpoints", "POST /bff/v1/sessions/{sid}/fork", "POST /bff/v1/sessions/{sid}/rewind",
		"POST /bff/v1/sessions/{sid}/rewind/preview", "GET /bff/v1/sessions/{sid}/timeline-operations/{operation_id}", "DELETE /bff/v1/sessions/{sid}/timeline-operations/{operation_id}",
		"POST /bff/v1/edge/pair/lookup", "POST /bff/v1/edge/pair/approve",
		"GET /bff/v1/edge/devices", "DELETE /bff/v1/edge/devices/{device_id}",
		"DELETE /bff/v1/edge/devices/{device_id}/mounts/{mount_id}",
		"GET /bff/v1/sessions/{sid}/edge-mount", "PUT /bff/v1/sessions/{sid}/edge-mount", "DELETE /bff/v1/sessions/{sid}/edge-mount",
		"GET /bff/v1/memory/core", "PUT /bff/v1/memory/core", "GET /bff/v1/memory/core/export", "POST /bff/v1/memory/core/import",
		"GET /bff/v1/memory/items", "POST /bff/v1/memory/items", "DELETE /bff/v1/memory/items/{memory_id}",
		"POST /bff/v1/memory/items/{memory_id}/correct",
		"GET /bff/v1/memory/items/{memory_id}/uses",
		"GET /bff/v1/memory/graph", "POST /bff/v1/memory/consolidate",
		"GET /bff/v1/memory/evidence", "POST /bff/v1/memory/evidence", "GET /bff/v1/memory/{memory_id}/evidence",
		"GET /bff/v1/inbox", "GET /bff/v1/inbox/metrics",
		"POST /bff/v1/inbox/{item_id}/approve", "POST /bff/v1/inbox/{item_id}/dismiss",
		"GET /bff/v1/triggers", "POST /bff/v1/triggers", "GET /bff/v1/triggers/{trigger_id}",
		"PUT /bff/v1/triggers/{trigger_id}", "DELETE /bff/v1/triggers/{trigger_id}", "POST /bff/v1/triggers/{trigger_id}/events",
		"GET /bff/v1/connectors", "POST /bff/v1/connectors/{provider}/authorize", "DELETE /bff/v1/connectors/{connection_id}",
		"GET /bff/v1/channels",
		"GET /bff/v1/orgs", "POST /bff/v1/orgs", "GET /bff/v1/orgs/{org_id}/members",
		"PUT /bff/v1/orgs/{org_id}/members/{user_id}", "DELETE /bff/v1/orgs/{org_id}/members/{user_id}",
	} {
		routes.Handle(route, ownerProxy)
	}
	routes.HandleFunc("GET /bff/v1/sessions/{sid}/im", a.imHistory)
	routes.HandleFunc("GET /bff/v1/sessions/{sid}/snapshot", a.view)
	routes.HandleFunc("GET /bff/v1/sessions/{sid}/stream", a.stream)
	a.routes = routes
	a.entry = telemetry.Middleware("bff.request", http.HandlerFunc(a.serve))
	return a, nil
}
func (a *Server) Close() error {
	err := closeCards(a.cards)
	a.client.CloseIdleConnections()
	return errors.Join(err, a.store.close())
}
func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(v)
}
func problem(w http.ResponseWriter, status int, code string) {
	fault.WriteHTTP(w, fault.HTTP(status, code, nil))
}
func (a *Server) get(ctx context.Context, path, auth string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(a.base.String(), "/")+path, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", auth)
	return a.client.Do(req)
}

func authorizationDeadline(header http.Header, start time.Time) (time.Time, int) {
	ttl := header.Values(api.AuthorizationTTLHeader)
	if len(ttl) != 1 {
		return time.Time{}, http.StatusBadGateway
	}
	if ttl[0] == "unbounded" {
		return time.Time{}, http.StatusOK
	}
	ms, err := strconv.ParseUint(ttl[0], 10, 63)
	if err != nil || ms > uint64(math.MaxInt64)/uint64(time.Millisecond) {
		return time.Time{}, http.StatusBadGateway
	}
	until := start.Add(time.Duration(ms) * time.Millisecond)
	if !time.Now().Before(until) {
		return time.Time{}, http.StatusUnauthorized
	}
	return until, http.StatusOK
}

// Forward the original SSE bytes with the gateway's verified lifetime applied to
// both hops. A stalled downstream socket can outlive the upstream response.
func (a *Server) proxyMissionStream(base *httputil.ReverseProxy, w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	life := sse.NewLifetime(r.Context(), time.Time{})
	defer life.Close()
	out := newStreamOutput(w)
	relay := *base
	relay.ModifyResponse = func(resp *http.Response) error {
		if resp.StatusCode == http.StatusOK {
			expires, status := authorizationDeadline(resp.Header, start)
			if status != http.StatusOK {
				return errors.New("invalid mission stream authorization lifetime")
			}
			life.Tighten(expires)
			if err := out.bind(life); err != nil {
				return err
			}
			resp.Body = &missionRelayBody{ReadCloser: resp.Body, ctx: life.Context()}
		}
		return base.ModifyResponse(resp)
	}
	a.serveRelay(&relay, out, r.WithContext(life.Context()))
}
func (a *Server) principal(ctx context.Context, sid, auth string) (principal, int) {
	if !strings.HasPrefix(auth, "Bearer ") || len(auth) > 16384 {
		return principal{}, 401
	}
	ctx, cancel := context.WithTimeout(ctx, 7*time.Second)
	defer cancel()
	// Charge the whole round trip against the gateway's remaining lifetime.
	start := time.Now()
	resp, err := a.get(ctx, "/v1/agent-api/sessions/"+url.PathEscape(sid), auth)
	if err != nil {
		return principal{}, http.StatusBadGateway
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		switch resp.StatusCode {
		case 401, 403, 404, 409, 429, 503:
			return principal{}, resp.StatusCode
		default:
			return principal{}, http.StatusBadGateway
		}
	}
	expires, status := authorizationDeadline(resp.Header, start)
	if status != http.StatusOK {
		return principal{}, status
	}
	if !expires.IsZero() {
		stop := time.AfterFunc(time.Until(expires), cancel)
		defer stop.Stop()
	}
	var session struct {
		ID         string            `json:"id"`
		AgentID    string            `json:"agent_id"`
		AppID      string            `json:"app_id"`
		Viewer     api.SessionViewer `json:"viewer"`
		DotID      string            `json:"dot_id"`
		Kind       string            `json:"kind"`
		Status     string            `json:"status"`
		ActiveHead *uint64           `json:"active_head_seq_no"`
		Revision   *uint64           `json:"lineage_revision"`
	}
	err = readIdentityJSON(resp.Body, 1<<20, &session, "viewer")
	if !expires.IsZero() && !time.Now().Before(expires) {
		return principal{}, http.StatusUnauthorized
	}
	if err != nil {
		return principal{}, http.StatusBadGateway
	}
	v := session.Viewer
	if session.ID != sid || traffic.RequireLive(ctx, v.TenantID, v.UserID) != nil || traffic.Reserved(v.ActorID) || v.AppID != session.AppID {
		return principal{}, 403
	}
	if v.AppID == "" && (v.ActorID != "" || v.ActorType != "" || strings.HasPrefix(v.TenantID, "app.")) {
		return principal{}, 403
	}
	if v.AppID != "" && (v.TenantID != "app."+v.AppID || (api.Participant{ActorID: v.ActorID, DisplayName: v.ActorID, ActorType: v.ActorType}).Validate() != nil) {
		return principal{}, 403
	}
	o := principal{viewer: v, session: sid, auth: auth, expires: expires, agent: session.AgentID}
	o.activePrimary = session.Kind == "PRIMARY_DOT" && session.Status == "ACTIVE"
	if session.DotID != "" && session.AgentID != "" && session.ActiveHead != nil && session.Revision != nil {
		o.im = imTimeline{dot: session.DotID, head: *session.ActiveHead, revision: *session.Revision}
	}
	return o, 200
}

var appCredentialHeaders = [...]string{"X-Lamp-App-Key", "X-Lamp-User-ID", "X-Lamp-Actor-ID", "X-Lamp-Actor-Type"}

func hasBearer(h http.Header) bool {
	value := h.Get("Authorization")
	return len(h.Values("Authorization")) == 1 && strings.HasPrefix(value, "Bearer ") && strings.TrimSpace(value[7:]) != "" && len(value) <= 16384
}

// Keep raw application keys outside projection workers. The gateway is the
// sole authority for the audience, subject, actor and lifetime of the token.
func (a *Server) projectionBearer(r *http.Request) (string, int) {
	if len(r.Header.Values("Authorization")) != 0 {
		for _, name := range appCredentialHeaders {
			if len(r.Header.Values(name)) != 0 {
				return "", http.StatusUnauthorized
			}
		}
		if hasBearer(r.Header) {
			return r.Header.Get("Authorization"), http.StatusOK
		}
		return "", http.StatusUnauthorized
	}
	if len(r.Header.Values("X-Lamp-App-Key")) != 1 {
		return "", http.StatusUnauthorized
	}
	ctx, cancel := context.WithTimeout(r.Context(), 7*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(a.base.String(), "/")+"/v1/agent-api/auth/token", nil)
	if err != nil {
		return "", http.StatusBadGateway
	}
	for _, name := range appCredentialHeaders {
		for _, value := range r.Header.Values(name) {
			req.Header.Add(name, value)
		}
	}
	resp, err := a.client.Do(req)
	if err != nil {
		return "", http.StatusBadGateway
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		switch resp.StatusCode {
		case 401, 403, 429, 503:
			return "", resp.StatusCode
		default:
			return "", http.StatusBadGateway
		}
	}
	var grant struct {
		Token string `json:"access_token"`
		Type  string `json:"token_type"`
	}
	if json.NewDecoder(io.LimitReader(resp.Body, 32768)).Decode(&grant) != nil || grant.Type != "Bearer" || grant.Token == "" || len(grant.Token) > 16377 || strings.ContainsAny(grant.Token, " \t\r\n") {
		return "", http.StatusBadGateway
	}
	return "Bearer " + grant.Token, http.StatusOK
}
func (a *Server) authorize(w http.ResponseWriter, r *http.Request) (principal, bool) {
	bearer, status := a.projectionBearer(r)
	if status != http.StatusOK {
		problem(w, status, "authentication_required")
		return principal{}, false
	}
	o, status := a.principal(r.Context(), r.PathValue("sid"), bearer)
	if status != 200 {
		problem(w, status, "session_unavailable")
		return principal{}, false
	}
	return o, true
}

func upstreamPath(p string) string {
	p = strings.TrimPrefix(p, "/bff/v1")
	parts := strings.Split(strings.Trim(p, "/"), "/")
	if len(parts) > 0 {
		switch parts[0] {
		case "auth":
			if p == "/auth/token" {
				return "/v1/agent-api" + p
			}
		case "call-handoffs", "specialists", "agents", "developer", "runs", "edge", "mission-control", "canvases", "plugins", "mcp", "memory", "inbox", "triggers", "channels", "skills":
			return "/v1/agent-api" + p
		case "me":
			if len(parts) > 1 && parts[1] == "agents" {
				return "/v1/agent-api" + p
			}
		case "sessions":
			if len(parts) == 2 {
				return "/v1/agent-api" + p
			}
			if len(parts) > 2 {
				switch parts[2] {
				case "messages", "prewarm", "runs", "queue", "steer", "artifacts", "edge-mount", "checkpoints", "fork", "rewind", "timeline-operations", "plan", "calls", "computer":
					return "/v1/agent-api" + p
				case "events":
					if len(parts) == 3 {
						return "/v1/agent-api" + p
					}
				}
			}
		}
	}
	return "/v1" + p
}

func (a *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// The business projection has no drill compartment. Reject before auth
	// lookup, view storage, hydration, or forwarding to the live gateway.
	if resilience.MarkedRequest(r.Header) || resilience.MarkedQuery(r.URL) {
		problem(w, http.StatusForbidden, "chaos_on_real_user_forbidden")
		return
	}
	if p, apiPath := strings.CutPrefix(r.URL.Path, "/bff/v1/"); apiPath && r.ContentLength != 0 && r.Body != nil {
		parts := strings.Split(p, "/")
		limit := int64(1 << 20)
		switch {
		case r.Method == http.MethodPost && len(parts) == 3 && parts[0] == "sessions" && parts[2] == "artifacts":
			limit = 0
		case r.Method == http.MethodPost && p == "media/upload" && strings.HasPrefix(strings.ToLower(r.Header.Get("Content-Type")), "multipart/"):
			limit = 0
		case p == "eval/runs":
			limit = 8 << 20
		case parts[0] == "call-handoffs":
			limit = 32 << 10
		case len(parts) == 3 && (parts[2] == "messages" || parts[2] == "queue"):
			limit = 256 << 10
		}
		if limit > 0 {
			if err := resilience.CheckPublicJSON(w, r, limit); err != nil {
				if errors.Is(err, resilience.ErrChaosOnRealUserForbidden) {
					fault.WriteHTTP(w, fault.HTTP(http.StatusForbidden, "chaos_on_real_user_forbidden", err))
				} else {
					problem(w, 413, "invalid_request")
				}
				return
			}
		}
	}
	a.entry.ServeHTTP(w, r)
}

func (a *Server) serve(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet && r.URL.EscapedPath() == inventoryPath {
		a.routes.ServeHTTP(w, r)
		return
	}
	if r.Method == http.MethodGet && r.URL.Path == "/healthz" {
		w.WriteHeader(200)
		return
	}
	if r.Method == http.MethodGet && r.URL.Path == "/readyz" {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if a.store.pg != nil && a.store.pg.PingContext(ctx) != nil {
			problem(w, 503, "view_store_unavailable")
			return
		}
		up, err := a.get(ctx, "/readyz", "")
		if err != nil {
			problem(w, 503, "gateway_unavailable")
			return
		}
		defer up.Body.Close()
		if up.StatusCode != http.StatusOK {
			problem(w, 503, "gateway_unavailable")
			return
		}
		w.WriteHeader(http.StatusOK)
		return
	}
	if !strings.HasPrefix(r.URL.Path, "/bff/v1/") {
		http.NotFound(w, r)
		return
	}
	p := strings.TrimPrefix(r.URL.Path, "/bff/v1/")
	if strings.Contains(strings.ToLower(r.URL.EscapedPath()), "%2f") || strings.ContainsAny(p, "\\\x00") {
		problem(w, 400, "invalid_path")
		return
	}
	parts := strings.Split(p, "/")
	for _, s := range parts {
		if s == "" || s == "." || s == ".." {
			problem(w, 400, "invalid_path")
			return
		}
	}

	if r.Method == http.MethodPost && len(parts) == 3 && (parts[0] == "agents" || parts[0] == "sessions") && (parts[2] == "messages" || parts[2] == "queue") {
		var body map[string]json.RawMessage
		in := json.NewDecoder(http.MaxBytesReader(w, r.Body, 256<<10))
		if in.Decode(&body) != nil || body == nil || in.Decode(&struct{}{}) != io.EOF {
			problem(w, 400, "invalid_message")
			return
		}
		var overrides map[string]json.RawMessage
		if raw := body["overrides"]; raw != nil {
			if err := json.Unmarshal(raw, &overrides); err != nil {
				problem(w, 400, "invalid_overrides")
				return
			}
			delete(overrides, "response_directives")
			body["overrides"], _ = json.Marshal(overrides)
		}
		body["response_directives"], _ = json.Marshal(a.directives)
		b, _ := json.Marshal(body)
		r.Body.Close()
		r.Body = io.NopCloser(bytes.NewReader(b))
		r.ContentLength = int64(len(b))
	}
	a.routes.ServeHTTP(w, r)
}
func appURL(v string) string {
	if s, ok := strings.CutPrefix(v, "/v1/agent-api/"); ok {
		return "/bff/v1/" + s
	}
	if s, ok := strings.CutPrefix(v, "/v1/"); ok {
		return "/bff/v1/" + s
	}
	return v
}
func adaptResponse(resp *http.Response) error {
	if resp.StatusCode >= 400 {
		return sanitizeGatewayFailure(resp)
	}
	p := resp.Request.URL.Path
	if resp.Request.Method == http.MethodPost && strings.HasPrefix(p, "/v1/agent-api/sessions/") && strings.HasSuffix(p, "/prewarm") {
		resp.Header.Set("Cache-Control", "no-store")
		return nil
	}
	history := strings.HasPrefix(p, "/v1/agent-api/sessions/") && strings.HasSuffix(p, "/events")
	rewrite := strings.HasSuffix(p, "/messages") || resp.Request.Method == http.MethodPost && strings.HasSuffix(p, "/queue") || strings.HasSuffix(p, "/takeover") || strings.HasSuffix(p, "/view") || strings.HasSuffix(p, "/access") || p == "/v1/realtime/calls" || p == "/v1/calls/tickets"
	if resp.StatusCode < 200 || resp.StatusCode >= 300 || (!history && !rewrite) || !strings.Contains(resp.Header.Get("Content-Type"), "application/json") {
		return nil
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, (32<<20)+1))
	if err != nil {
		return err
	}
	if len(data) > 32<<20 {
		return errors.New("gateway response too large")
	}
	if history {
		var rows []fields
		if err = json.Unmarshal(data, &rows); err != nil {
			return err
		}
		for i, row := range rows {
			rows[i] = displayHistory(row)
		}
		data, err = json.Marshal(rows)
	} else {
		var result map[string]json.RawMessage
		if err = json.Unmarshal(data, &result); err != nil {
			return err
		}
		for _, k := range []string{"url", "stream_url", "signaling_url"} {
			var s string
			if json.Unmarshal(result[k], &s) == nil && appURL(s) != s {
				result[k], _ = json.Marshal(appURL(s))
			}
		}
		data, err = json.Marshal(result)
	}
	if err != nil {
		return err
	}
	resp.Body = io.NopCloser(bytes.NewReader(data))
	resp.ContentLength = int64(len(data))
	resp.Header.Del("Content-Length")
	resp.Header.Del("ETag")
	return nil
}

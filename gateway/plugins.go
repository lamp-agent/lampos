package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strings"
	"time"

	"fmt"
	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/harness/middleware"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/harness/tools"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/plugin"
	"github.com/lamp-agent/lampos/pkg/plugin/extension"
	extstore "github.com/lamp-agent/lampos/pkg/plugin/extension/store"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/providers/mediagen"
	"github.com/lamp-agent/lampos/providers/search"
)

const pluginPrefix = agentAPIPrefix + "/plugins"

// Reject foreign slots and inert metadata before any plugin starts. Each other
// service owns its own registration callback and its own dispatch authority.
func validateRuntimeSlots(r *plugin.Registry) error {
	for _, d := range r.Describe() {
		p, _ := r.Lookup(d.ID)
		valid := false
		switch d.Kind {
		case plugin.SlotProvider:
			switch p.(type) {
			case providers.ProviderPlugin, providers.EmbeddingPlugin, providers.RealtimePlugin, mediagen.ProviderPlugin, search.ProviderPlugin:
				valid = true
			}
		case plugin.SlotHarnessMiddleware:
			_, valid = p.(middleware.HarnessMiddleware)
		case plugin.SlotToolAndPack:
			_, valid = p.(tools.ToolAndPackPlugin)
		}
		if !valid {
			return fmt.Errorf("%w: unsupported runtime plugin %q (%s)", plugin.ErrInvalid, d.ID, d.Kind)
		}
	}
	return nil
}

// Only the authenticated gateway may populate these caller fields. No caller
// supplied tenant, actor or user is accepted in a package or query string.
type pluginRequest struct {
	Owner                                                                    api.Scope
	Action, AgentID, AppID, SessionID, Actor, ActorType, PackageID, CardType string
	Document                                                                 []byte
	MCPInstall                                                               mcpInstallOptions
}
type packageSummary struct {
	ID        string   `json:"id"`
	Version   string   `json:"version"`
	Tools     []string `json:"tools"`
	Enrichers []string `json:"enrichers"`
	Triggers  []string `json:"triggers"`
}
type pluginReply struct {
	Plugins    []plugin.Descriptor  `json:"plugins"`
	Extensions []packageSummary     `json:"extensions"`
	Enrichers  []extension.Enricher `json:"enrichers,omitempty"`
	MCPServers []string             `json:"mcp_servers,omitempty"`
	MCPAccess  map[string]mcpAccess `json:"mcp_access,omitempty"`
}

func (s *service) mountPlugins(mux *http.ServeMux) {
	for _, route := range []string{"GET " + pluginPrefix, "POST " + pluginPrefix + "/install", "DELETE " + pluginPrefix + "/{package_id}", "GET " + pluginPrefix + "/cards"} {
		mux.HandleFunc(route, s.authenticated(s.pluginHTTP))
	}
}

func (s *service) pluginHTTP(w http.ResponseWriter, r *http.Request, owner api.Scope) {
	w.Header().Set("Cache-Control", "private, no-store")
	ctx, cancel := context.WithTimeout(r.Context(), 12*time.Second)
	defer cancel()
	if limit := authorizationDeadline(ctx); !limit.IsZero() {
		var stop context.CancelFunc
		ctx, stop = context.WithDeadline(ctx, limit)
		defer stop()
	}
	args, err := url.ParseQuery(r.URL.RawQuery)
	cards := r.Pattern == "GET "+pluginPrefix+"/cards"
	if err != nil || !cards && len(args) > 1 || cards && len(args) != 2 {
		fail(w, api.ErrInvalid)
		return
	}
	for k, vs := range args {
		if len(vs) != 1 || vs[0] == "" || cards && k != "session_id" && k != "card_type" || !cards && k != "agent_id" && k != "app_id" {
			fail(w, api.ErrInvalid)
			return
		}
	}
	q := pluginRequest{Owner: owner, AgentID: args.Get("agent_id"), AppID: args.Get("app_id"), SessionID: args.Get("session_id"), CardType: args.Get("card_type")}
	if p, ok := appCaller(ctx); ok {
		if q.AppID != "" && p.Policy.ID != q.AppID || q.AgentID != "" {
			fail(w, api.ErrForbidden)
			return
		}
		q.Actor, q.ActorType = p.Actor, p.ActorType
	}
	switch r.Pattern {
	case "GET " + pluginPrefix + "/cards":
		if !validCallID(q.SessionID) || len(q.CardType) > 64 {
			fail(w, api.ErrInvalid)
			return
		}
		q.Action = "cards"
	case "GET " + pluginPrefix:
		q.Action = "list"
	case "POST " + pluginPrefix + "/install":
		kind, _, e := mime.ParseMediaType(r.Header.Get("Content-Type"))
		if e != nil || (kind != "application/json" && kind != "application/yaml" && kind != "application/x-yaml" && kind != "text/yaml") {
			callProblem(w, http.StatusUnsupportedMediaType, "unsupported_manifest")
			return
		}
		q.Document, err = io.ReadAll(http.MaxBytesReader(w, r.Body, extension.MaxManifestBytes))
		if err != nil || len(q.Document) == 0 || kind == "application/json" && !json.Valid(q.Document) {
			fail(w, api.ErrInvalid)
			return
		}
		q.Action = "install"
	case "DELETE " + pluginPrefix + "/{package_id}":
		q.Action = "remove"
		q.PackageID = r.PathValue("package_id")
	default:
		fail(w, api.ErrInvalid)
		return
	}
	if q.Action != "cards" && q.SessionID != "" {
		fail(w, api.ErrInvalid)
		return
	}
	out, err := s.callPlugins(ctx, q)
	if err != nil {
		workbenchError(w, err)
		return
	}
	if q.Action == "cards" {
		if out.Enrichers == nil {
			out.Enrichers = []extension.Enricher{}
		}
		writeJSON(w, 200, map[string]any{"enrichers": out.Enrichers})
		return
	}
	if q.Action == "list" {
		if s.appInventory != nil {
			out.Plugins = extstore.Merge(out.Plugins, s.appInventory(ctx))
		} else if s.config.AppPluginURL != "" {
			cards, err := s.remoteAppInventory(ctx)
			if err != nil {
				w.Header().Set("X-Lamp-Plugin-Inventory-Partial", "app")
			} else {
				out.Plugins = extstore.Merge(out.Plugins, cards)
			}
		}
		if s.edgeRouter != nil {
			out.Plugins = extstore.Merge(out.Plugins, s.edgeRouter.PluginDescriptors(ctx))
		}
		if s.hands != nil && !strings.HasPrefix(owner.TenantID, "app.") {
			out.Plugins = extstore.Merge(out.Plugins, s.computerPlugins(ctx, owner))
		}
	}
	writeJSON(w, 200, out)
}

// The BFF owns its registry and never opens a connection to runtime storage.
// Query only an operator-pinned origin with a fresh, audience-bound workload
// credential. Never forward the browser request, cookies or Authorization.
func (s *service) remoteAppInventory(ctx context.Context) ([]plugin.Descriptor, error) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	origin, err := interopOrigin(s.config.AppPluginURL)
	if err != nil {
		return nil, err
	}
	token, err := s.config.authorities[identity.Gateway].MintWorkload(identity.App)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, origin+"/internal/v1/plugins", nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	client := &http.Client{Transport: telemetry.Transport(&http.Transport{DisableKeepAlives: true, DisableCompression: true, MaxResponseHeaderBytes: 16384}), CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	res, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	var reply struct {
		Plugins []plugin.Descriptor `json:"plugins"`
	}
	const max = 4 << 20
	b, err := io.ReadAll(io.LimitReader(res.Body, max+1))
	if err != nil || res.StatusCode != 200 || len(b) > max || json.Unmarshal(b, &reply) != nil || reply.Plugins == nil {
		return nil, plugin.ErrUnavailable
	}
	for i := range reply.Plugins {
		d := &reply.Plugins[i]
		d.ConfigSchema = plugin.PublicSchema(d.ConfigSchema)
		if d.Kind != plugin.SlotBFFEnricher || d.ConfigSchema == nil || d.ID == "" || d.Version == "" || d.Health != "healthy" && d.Health != "unhealthy" {
			return nil, plugin.ErrInvalid
		}
	}
	return reply.Plugins, nil
}

func (s *service) computerPlugins(ctx context.Context, owner api.Scope) []plugin.Descriptor {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	scope, ok := hands.DesktopPermission("status")
	if !ok {
		return nil
	}
	ctx, err := s.userComputerContext(ctx, owner, "", scope)
	if err != nil {
		return nil
	}
	session, err := executionSession(ctx, owner, "")
	if err != nil {
		return nil
	}
	client, err := s.hands.forOwner(owner)
	if err != nil {
		return nil
	}
	raw, err := client.PluginDescriptors(ctx, owner, session.ID, session.AgentID, session.AgentVersion)
	var ds []plugin.Descriptor
	if err != nil || json.Unmarshal(raw, &ds) != nil {
		return nil
	}
	return ds
}

func (s *service) callPlugins(ctx context.Context, q pluginRequest) (pluginReply, error) {
	if s.brain == nil || s.roles.Harness {
		return s.localPlugins(ctx, q)
	}
	var out pluginReply
	body, err := s.brain.post(ctx, "Plugins", q)
	if err != nil {
		return out, err
	}
	defer body.Close()
	err = decodeCallJSON(io.LimitReader(body, 12<<20), &out)
	return out, err
}

func (s *service) rpcPlugins(w http.ResponseWriter, r *http.Request) {
	var q pluginRequest
	if decodeCallJSON(http.MaxBytesReader(w, r.Body, 512<<10), &q) != nil {
		fail(w, api.ErrInvalid)
		return
	}
	out, err := s.localPlugins(r.Context(), q)
	if err != nil {
		workbenchError(w, err)
		return
	}
	writeJSON(w, 200, out)
}

// Authorization is resolved against current records on every request. Installed
// definitions are scoped to an app for business sessions and to an Agent for
// personal sessions. They never propagate from one authority to the other.
func (s *service) pluginScope(ctx context.Context, q pluginRequest) (extension.Scope, error) {
	sc := extension.Scope{TenantID: q.Owner.TenantID, AgentID: q.AgentID, AppID: q.AppID}
	app, business := strings.CutPrefix(q.Owner.TenantID, "app.")
	if q.Action == "cards" {
		if !validCallID(q.SessionID) || len(q.CardType) == 0 || len(q.CardType) > 64 || q.AgentID != "" || q.AppID != "" || s.repo == nil {
			return sc, api.ErrInvalid
		}
		session, err := s.repo.Get(ctx, q.Owner, q.SessionID)
		if err != nil {
			return sc, err
		}
		if session.Owner != q.Owner || (business && session.AppID != app) || (!business && session.AppID != "") {
			return sc, api.ErrForbidden
		}
		if err = s.authorizeAppAgent(ctx, q.Owner, session.AgentID); err != nil {
			return sc, err
		}
		if _, err = s.agents.Resolve(ctx, q.Owner, session.AgentID, 0); err != nil {
			return sc, api.ErrForbidden
		}
		if business {
			p := api.Participant{ActorID: q.Actor, ActorType: q.ActorType}
			if err = store.AuthorizeSessionParticipant(api.WithInitiatingParticipant(ctx, p), s.repo, session); err != nil {
				return sc, err
			}
			sc.AppID = app
		} else {
			sc.AgentID = session.AgentID
		}
		return sc, sc.Validate()
	}
	if q.Action == "list" && sc.AgentID == "" && sc.AppID == "" {
		return sc, nil
	}
	if err := sc.Validate(); err != nil {
		return sc, err
	}
	if business {
		if app != sc.AppID || sc.AgentID != "" {
			return sc, api.ErrForbidden
		}
		_, err := s.localAppPolicy(ctx, appLookup{ID: app})
		return sc, err
	}
	if sc.AppID != "" {
		return sc, api.ErrForbidden
	}
	snap, err := s.agents.Get(ctx, q.Owner, sc.AgentID, 0)
	if err != nil {
		return sc, interopAccessError(err)
	}
	if snap.Definition.Visibility == registry.System || snap.Definition.OwnerUserID != q.Owner.UserID {
		return sc, api.ErrForbidden
	}
	return sc, nil
}

func (s *service) localPlugins(ctx context.Context, q pluginRequest) (pluginReply, error) {
	if q.Action == "mcp.list" || q.Action == "mcp.install" || q.Action == "mcp.remove" {
		return s.localMCPHub(ctx, q)
	}
	out := pluginReply{Plugins: []plugin.Descriptor{}, Extensions: []packageSummary{}}
	if !s.roles.Harness || s.extensions == nil || s.agents == nil {
		return out, errWorkbenchUnavailable
	}
	if q.Owner.Validate() != nil {
		return out, api.ErrInvalid
	}
	role := "viewer"
	if q.Action == "install" || q.Action == "remove" {
		role = "member"
	}
	if err := s.guardOrgRole(ctx, q.Owner, role); err != nil {
		return out, err
	}
	sc, err := s.pluginScope(ctx, q)
	if err != nil {
		return out, err
	}
	switch q.Action {
	case "install":
		m, e := extension.Parse(q.Document)
		if e != nil {
			return out, api.ErrInvalid
		}
		if len(m.Tools) > 0 {
			if e = s.validateExtensionTools(ctx, q.Owner, sc, m.Tools); e != nil {
				return out, e
			}
		}
		err = s.extensions.Install(ctx, sc, m)
		if errors.Is(err, extstore.ErrConflict) {
			err = api.ErrConflict
		}
		if err == nil {
			out.addPackage(m)
		}
		return out, err
	case "remove":
		if !extension.ValidID(q.PackageID) {
			return out, api.ErrInvalid
		}
		err = s.extensions.Remove(ctx, sc, q.PackageID)
		if errors.Is(err, extstore.ErrNotFound) {
			err = store.ErrNotFound
		}
		return out, err
	case "cards", "list":
		if sc.AgentID != "" || sc.AppID != "" {
			ms, e := s.extensions.List(ctx, sc)
			if e != nil {
				return out, e
			}
			for _, m := range ms {
				if q.Action == "cards" {
					for _, binding := range m.Enrichers {
						if binding.CardType == q.CardType {
							out.Enrichers = append(out.Enrichers, binding)
						}
					}
				} else {
					out.addPackage(m)
				}
			}
		}
		if q.Action == "cards" {
			return out, nil
		}
		if s.plugins != nil {
			out.Plugins = extstore.Merge(out.Plugins, s.plugins.List(ctx))
		}
		if s.pulseHost != nil {
			out.Plugins = extstore.Merge(out.Plugins, s.pulseHost.PluginDescriptors(ctx))
		}
		if s.db != nil && s.config.Storage.Driver == "postgres" {
			live, e := extstore.Live(ctx, s.db)
			if e != nil {
				return out, e
			}
			out.Plugins = extstore.Merge(out.Plugins, live)
		}
		return out, nil
	default:
		return out, api.ErrInvalid
	}
}

// Describe installed bindings without exporting endpoints, scripts, secret
// references or test credentials. "installed" is not a remote availability probe.
func (out *pluginReply) addPackage(m extension.Manifest) {
	summary := packageSummary{m.ID, m.Version, []string{}, []string{}, []string{}}
	add := func(kind plugin.Kind, id string) {
		out.Plugins = append(out.Plugins, plugin.Descriptor{ID: "extension." + m.ID + "/" + string(kind) + "/" + id, Version: m.Version, Kind: kind, Health: "installed", ConfigSchema: json.RawMessage(`{"type":"object","additionalProperties":false}`)})
	}
	for _, t := range m.Tools {
		summary.Tools = append(summary.Tools, t.Name)
		add(plugin.SlotToolAndPack, t.Name)
	}
	for _, e := range m.Enrichers {
		summary.Enrichers = append(summary.Enrichers, e.CardType)
		add(plugin.SlotBFFEnricher, e.CardType)
	}
	for _, a := range m.Triggers {
		summary.Triggers = append(summary.Triggers, a.Source)
		add(plugin.SlotTriggerAdapter, a.Source)
	}
	out.Extensions = append(out.Extensions, summary)
}

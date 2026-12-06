package gateway

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	policy "github.com/lamp-agent/lampos/api/interop"
	"github.com/lamp-agent/lampos/gateway/interop"
	"github.com/lamp-agent/lampos/gateway/interop/a2a"
	"github.com/lamp-agent/lampos/gateway/interop/mcp"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/admission"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

const (
	interopManagement = agentAPIPrefix + "/agents/{agent_id}/interop"
	mcpEndpoint       = "/mcp/v1/agents/{agent_id}"
	a2aEndpoint       = "/a2a/v1/agents/{agent_id}"
	defaultCard       = "/.well-known/agent.json"
)

func supportsInterop(cfg Config, roles Roles) bool {
	return roles.Gateway && !cfg.internalOnly && (roles.Harness || cfg.RuntimeURL != "")
}

func interopRoute(r *http.Request) bool {
	switch r.Pattern {
	case "GET " + mcpEndpoint, "POST " + mcpEndpoint, "DELETE " + mcpEndpoint, "GET " + defaultCard, "GET " + a2aEndpoint + "/agent.json", "POST " + a2aEndpoint:
		return true
	}
	return false
}

func interopOrigin(raw string) (string, error) {
	o, err := browserOrigin(raw)
	if err != nil || !strings.HasPrefix(o, "https://") && !isLocalHost(strings.TrimPrefix(o, "http://")) {
		return "", errors.New("interop_public_origin requires an exact HTTPS origin or a loopback development origin")
	}
	return o, nil
}

// Never use proxy-supplied host headers to construct an endpoint into which a
// client will insert credentials. Only the direct loopback fixture may infer it.
func (s *service) publicInteropOrigin(r *http.Request) string {
	if s.config.InteropPublicOrigin != "" {
		return s.config.InteropPublicOrigin
	}
	if isLocalHost(r.Host) && isLocalHost(r.RemoteAddr) {
		scheme := "http://"
		if r.TLS != nil {
			scheme = "https://"
		}
		origin, _ := interopOrigin(scheme + r.Host)
		return origin
	}
	return ""
}

func (s *service) mountInterop(mux *http.ServeMux) {
	b := interopBackend{s}
	var sessions mcp.SessionStore
	if s.cache != nil {
		sessions = newValkeyMCPSessions(s.cache)
	}
	m, a := mcp.NewWithSessionStore(b, telemetry.Restore, sessions), a2a.New(b)
	handle := func(w http.ResponseWriter, r *http.Request, owner api.Scope) {
		w.Header().Set("Cache-Control", "private, no-store")
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		ctx := r.Context()
		if expires := authorizationDeadline(ctx); !expires.IsZero() {
			if !time.Now().Before(expires) {
				callProblem(w, 401, "authorization_expired")
				return
			}
			var cancel context.CancelFunc
			ctx, cancel = context.WithDeadline(ctx, expires)
			defer cancel()
			controller := http.NewResponseController(w)
			_ = controller.SetReadDeadline(expires)
			_ = controller.SetWriteDeadline(expires)
		}
		if len(r.Header.Values("Authorization")) > 1 {
			fail(w, api.ErrForbidden)
			return
		}
		agent := r.PathValue("agent_id")
		if !api.ValidAgentID(agent) {
			fail(w, api.ErrInvalid)
			return
		}
		c := interop.Caller{Owner: owner, AgentID: agent}
		if p, ok := appCaller(ctx); ok {
			c.AppID, c.ActorID, c.ActorType = p.Policy.ID, p.Actor, p.ActorType
			if c.ActorType == "" {
				c.ActorType = "HUMAN"
			}
			if v := r.Header.Values("X-Lamp-Bot-Hop-Count"); len(v) > 0 {
				n, err := strconv.Atoi(v[0])
				if len(v) != 1 || err != nil || n < 1 || n > 255 || c.ActorType != "AGENT" {
					fail(w, api.ErrInvalid)
					return
				}
				c.BotHopCount = n
			}
		}
		// Pin this stream to the authenticated viewer. Expiry and key rotation
		// invalidate future reads even when a caller retains a protocol session ID.
		ctx = context.WithValue(ctx, interopRecheckKey{}, func(ctx context.Context) error {
			if c.AppID == "" {
				v, _, ok := s.access.authenticateDeadline(r)
				if !ok || v != owner || s.guardOrgRequest(r.WithContext(ctx), owner) != nil {
					return api.ErrForbidden
				}
			} else {
				p, e := s.authenticatedApp(r.WithContext(ctx))
				if e != nil {
					return api.ErrForbidden
				}
				if p.ActorType == "" {
					p.ActorType = "HUMAN"
				}
				if p.Owner != owner || p.Policy.ID != c.AppID || p.Actor != c.ActorID || p.ActorType != c.ActorType || !slices.Contains(p.Policy.Allowed, agent) {
					return api.ErrForbidden
				}
			}
			return ctx.Err()
		})
		origin := s.publicInteropOrigin(r)
		if origin != "" {
			w.Header().Set("X-Lamp-Interop-Origin", origin)
		}
		if !interopRoute(r) && !strings.HasSuffix(r.Pattern, "/card") {
			req := interopRPC{Mode: "config", Caller: c}
			if r.Method == http.MethodPut {
				if err := decodeCallJSON(http.MaxBytesReader(w, r.Body, 512<<10), &req.Put); err != nil || req.Put == nil {
					fail(w, api.ErrInvalid)
					return
				}
			}
			res, err := s.callInterop(ctx, req)
			if err != nil {
				workbenchError(w, err)
				return
			}
			writeJSON(w, http.StatusOK, res.Caller.Policy)
			return
		}
		c.Protocol = "a2a"
		if strings.HasSuffix(r.Pattern, mcpEndpoint) {
			c.Protocol = "mcp"
		}
		mode := "open"
		if !interopRoute(r) {
			mode = "preview"
		}
		res, err := s.callInterop(ctx, interopRPC{Mode: mode, Caller: c, AllowControl: r.Method == http.MethodPost})
		if err != nil {
			workbenchError(w, err)
			return
		}
		c = res.Caller
		ctx = interop.WithStreamAdmission(ctx, func(w http.ResponseWriter) func() {
			lease := s.streams.AdmitHTTP(w, owner, admission.EventStream)
			if lease == nil {
				return nil
			}
			return lease.Release
		})
		r = r.WithContext(ctx)
		if c.Protocol == "mcp" {
			m.Serve(w, r, c)
			return
		}
		if r.Method == http.MethodGet && origin == "" {
			callProblem(w, 503, "interop_origin_required")
			return
		}
		c.ServiceURL = origin + "/a2a/v1/agents/" + agent
		a.Serve(w, r, c)
	}
	authenticated := s.authenticated(handle)
	for _, route := range []string{"GET " + mcpEndpoint, "POST " + mcpEndpoint, "DELETE " + mcpEndpoint, "GET " + a2aEndpoint + "/agent.json", "POST " + a2aEndpoint, "GET " + interopManagement, "PUT " + interopManagement, "GET " + interopManagement + "/card"} {
		mux.HandleFunc(route, authenticated)
	}
	mux.HandleFunc("GET "+defaultCard, func(w http.ResponseWriter, r *http.Request) {
		r.SetPathValue("agent_id", api.DefaultAgentID)
		authenticated(w, r)
	})
}

func interopControl(q interop.Request) bool {
	switch q.Action {
	case interop.Check, interop.Get, interop.Events, interop.Cancel, interop.PushGet:
		return true
	case interop.PushSet:
		return q.Push == nil
	case interop.Respond:
		return q.Decision.Decision == store.Reject
	}
	return false
}

type interopRecheckKey struct{}
type interopBackend struct{ s *service }

func (b interopBackend) Execute(ctx context.Context, c interop.Caller, q interop.Request) (interop.Reply, error) {
	if check, ok := ctx.Value(interopRecheckKey{}).(func(context.Context) error); ok {
		if err := check(ctx); err != nil {
			return interop.Reply{}, err
		}
	}
	name := "a2a.execute"
	if c.Protocol == "mcp" {
		name = "mcp.execute"
	}
	version, _ := strconv.Atoi(c.Version)
	ctx = telemetry.WithCorrelation(ctx, telemetry.Correlation{
		UserID: c.Owner.UserID, AppID: c.AppID, AgentID: c.AgentID, AgentName: c.Name, AgentVersion: version,
	})
	ctx, span := telemetry.Start(ctx, name)
	// The runtime always re-resolves the policy. Preserve a narrower trust
	// decision taken at admission even if a concurrent edit widens the grant.
	untrusted := c.Policy.ExternalCallerTrustLevel != policy.TrustedDelegate
	c.Policy = policy.Config{}
	c.Name, c.Description, c.ServiceURL, c.Skills = "", "", "", nil
	res, err := b.s.callInterop(ctx, interopRPC{Mode: "execute", Caller: c, Request: q, Untrusted: untrusted})
	telemetry.End(span, err)
	if errors.Is(err, store.ErrNotFound) || errors.Is(err, registry.ErrNotFound) {
		err = fs.ErrNotExist
	}
	return res.Reply, err
}

type interopRPC struct {
	Mode         string
	Caller       interop.Caller
	Request      interop.Request
	Untrusted    bool
	AllowControl bool
	Put          *policy.Config
}
type interopResult struct {
	Caller interop.Caller
	Reply  interop.Reply
}

func (s *service) callInterop(ctx context.Context, q interopRPC) (interopResult, error) {
	if s.brain == nil || s.roles.Harness {
		return s.localInterop(ctx, q)
	}
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	var res interopResult
	body, err := s.brain.post(ctx, "Interop", q)
	if err != nil {
		return res, err
	}
	defer body.Close()
	err = decodeCallJSON(io.LimitReader(body, 48<<20), &res)
	return res, err
}

func (s *service) rpcInterop(w http.ResponseWriter, r *http.Request) {
	var q interopRPC
	if decodeCallJSON(http.MaxBytesReader(w, r.Body, 2<<20), &q) != nil {
		fail(w, api.ErrInvalid)
		return
	}
	out, err := s.localInterop(r.Context(), q)
	if err != nil {
		workbenchError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *service) localInterop(ctx context.Context, q interopRPC) (interopResult, error) {
	var out interopResult
	c := q.Caller
	if !s.roles.Harness || s.agents == nil || s.repo == nil {
		return out, errWorkbenchUnavailable
	}
	if c.Owner.Validate() != nil || !api.ValidAgentID(c.AgentID) {
		return out, api.ErrInvalid
	}
	if app, ok := strings.CutPrefix(c.Owner.TenantID, "app."); ok != (c.AppID != "") || ok && app != c.AppID {
		return out, api.ErrForbidden
	}
	role := "member"
	if q.Mode == "preview" || q.Mode == "config" && q.Put == nil {
		role = "viewer"
	}
	if err := s.guardOrgRole(ctx, c.Owner, role); err != nil {
		return out, err
	}
	if q.Mode == "config" {
		p, err := s.interopConfig(ctx, c.Owner, c.AgentID, q.Put)
		out.Caller.Policy = p
		return out, err
	}
	if q.Mode != "open" && q.Mode != "execute" && q.Mode != "preview" {
		return out, api.ErrInvalid
	}
	var err error
	if q.Mode == "preview" {
		c.Policy, err = s.interopConfig(ctx, c.Owner, c.AgentID, nil)
		if err == nil && (!c.Policy.A2AEnabled || c.Protocol != "a2a") {
			err = api.ErrForbidden
		}
	} else {
		if q.Mode == "open" && c.AgentID == api.DefaultAgentID {
			if _, _, err = s.repo.EnsureDot(ctx, c.Owner); err != nil {
				return out, err
			}
		}
		c.Policy, err = s.interopAccess(ctx, c.Owner, c.AgentID, c.AppID, c.Protocol, q.Mode == "open")
	}
	if err != nil {
		return out, err
	}
	var snap registry.Snapshot
	if q.Mode == "preview" {
		snap, err = s.agents.Get(ctx, c.Owner, c.AgentID, 0)
	} else {
		snap, err = s.agents.Resolve(ctx, c.Owner, c.AgentID, 0)
	}
	if err != nil {
		return out, interopAccessError(err)
	}
	if q.Mode != "execute" {
		if q.Mode == "open" {
			if err = s.checkInteropQuota(ctx, c, snap, ""); err != nil {
				// A caller must be able to stop or observe already admitted work.
				if !q.AllowControl || !errors.Is(err, api.ErrQuotaExceeded) {
					return out, err
				}
				c.QuotaExhausted = true
			}
		}
		c.Name = c.AgentID
		c.Version = strconv.Itoa(snap.Version.Version)
		c.Description = strings.Join(c.Policy.ExposedSkillsSummary, " 路 ")
		if c.Description == "" {
			c.Description = "lamp " + snap.Definition.Archetype + " Agent"
		}
		c.Skills = nil
		for _, skill := range snap.Version.MountedSkills {
			c.Skills = append(c.Skills, skill.SkillName)
		}
		c.PushEnabled = s.db != nil && s.config.Storage.Driver == "postgres"
		out.Caller = c
		return out, nil
	}
	ctx, err = interopParticipant(ctx, c)
	if err != nil {
		return out, err
	}
	if q.Untrusted || c.Policy.ExternalCallerTrustLevel != policy.TrustedDelegate {
		ctx = withUntrustedInterop(ctx)
	}
	if c.Version != strconv.Itoa(snap.Version.Version) {
		return out, api.ErrConflict
	}
	if c.QuotaExhausted && !interopControl(q.Request) {
		return out, api.ErrQuotaExceeded
	}
	switch q.Request.Action {
	case interop.Check:
		return out, nil
	case interop.List, interop.Read:
		if c.Protocol != "mcp" {
			return out, api.ErrForbidden
		}
		out.Reply, err = s.interopResources(ctx, c, q.Request)
	default:
		out.Reply, err = s.bindInterop(ctx, c, q.Request, func(req interop.Request, runID string) (interop.Reply, error) {
			if e := s.checkInteropQuota(ctx, c, snap, runID); e != nil {
				if !interopControl(req) || !errors.Is(e, api.ErrQuotaExceeded) {
					return interop.Reply{}, e
				}
			}
			if req.Action == interop.PushSet || req.Action == interop.PushGet {
				if s.db == nil {
					return interop.Reply{}, api.ErrForbidden
				}
				task, e := s.interopRun(ctx, c, interop.Request{Action: interop.Get, SessionID: req.SessionID}, runID)
				if e != nil {
					return interop.Reply{}, e
				}
				task.Task.ID = req.TaskID
				return s.interopPush(ctx, c, task.Task, req)
			}
			return s.interopRun(ctx, c, req, runID)
		})
		if err == nil && out.Reply.Task.Status == string(store.RunCompleted) && q.Request.Action != interop.PushSet && q.Request.Action != interop.PushGet {
			out.Reply.Task.Resources, err = s.interopOutputs(ctx, c, out.Reply.Task)
		}
	}
	return out, err
}

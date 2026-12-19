package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/browserflow"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
)

type createAgent struct {
	ID         string           `json:"agent_id"`
	Visibility string           `json:"visibility"`
	Archetype  string           `json:"archetype"`
	Version    registry.Version `json:"version"`
}

type agentRequest struct {
	Action    string
	Owner     api.Scope
	ID, Title string
	SessionID string
	Version   int
	Create    createAgent
	Blueprint registry.Version
	Install   registry.InstallOptions
	Import    *skillImportRequest `json:",omitempty"`
}

type agentReply struct {
	Specialists []specialistCard `json:"specialists,omitempty"`
	Definitions []registry.Definition
	Bindings    []registry.Binding
	Snapshot    registry.Snapshot
	Binding     registry.Binding
	Version     registry.Version
	Session      sessionInfo
	Imported     *skillImportReceipt   `json:",omitempty"`
	ImportedList []*skillImportReceipt `json:",omitempty"`
}

func (s *service) mountAgents(mux *http.ServeMux) {
	s.mountAgentCatalog(mux, "/v1")
	mux.HandleFunc("POST /v1/agents/{agent_id}/messages", s.authenticated(s.agentMessage))
}

func (s *service) mountAgentCatalog(mux *http.ServeMux, prefix string) {
	for route, action := range map[string]string{
		"GET /agents": "list", "GET /agents/{agent_id}": "get", "POST /agents": "create",
		"POST /agents/{agent_id}/versions": "publish", "GET /me/agents": "bindings",
		"POST /me/agents/{agent_id}/install": "install", "POST /agents/{agent_id}/sessions": "session",
	} {
		method, path, _ := strings.Cut(route, " ")
		mux.HandleFunc(method+" "+prefix+path, s.authenticated(func(w http.ResponseWriter, r *http.Request, o api.Scope) {
			q := agentRequest{Action: action, Owner: o, ID: r.PathValue("agent_id")}
			if q.ID != "" && !api.ValidAgentID(q.ID) {
				fail(w, api.ErrInvalid)
				return
			}
			body := http.MaxBytesReader(w, r.Body, 256<<10)
			var err error
			switch action {
			case "get":
				if values, ok := r.URL.Query()["version"]; ok {
					if len(values) != 1 {
						err = api.ErrInvalid
					} else {
						q.Version, err = strconv.Atoi(values[0])
						if q.Version < 1 {
							err = api.ErrInvalid
						}
					}
				}
			case "create":
				err = decodeCallJSON(body, &q.Create)
			case "publish":
				err = decodeCallJSON(body, &q.Blueprint)
				if err == nil {
					q.Version, err = publicationRevision(r.Header.Values("If-Match"))
				}
			case "install":
				if r.ContentLength != 0 {
					err = decodeCallJSON(body, &q.Install)
				}
			case "session":
				var in struct {
					Title string `json:"title"`
				}
				if r.ContentLength != 0 {
					err = decodeCallJSON(body, &in)
				}
				q.Title = strings.TrimSpace(in.Title)
				if utf8.RuneCountInString(q.Title) > 200 || strings.ContainsRune(q.Title, 0) {
					err = api.ErrInvalid
				}
			}
			if err != nil {
				fail(w, api.ErrInvalid)
				return
			}
			principal, isApp := appCaller(r.Context())
			if isApp && action == "create" && !slices.Contains(principal.Policy.Allowed, q.Create.ID) {
				fail(w, api.ErrForbidden)
				return
			}
			reply, err := s.agentControl(r.Context(), q)
			if err != nil {
				if action == "publish" && q.Version > 0 && errors.Is(err, api.ErrConflict) {
					callProblem(w, http.StatusPreconditionFailed, "agent_revision_changed")
					return
				}
				workbenchError(w, err)
				return
			}
			switch action {
			case "list":
				if isApp {
					reply.Definitions = slices.DeleteFunc(reply.Definitions, func(d registry.Definition) bool { return !slices.Contains(principal.Policy.Allowed, d.ID) })
				}
				writeWorkbenchList(w, reply.Definitions)
			case "bindings":
				if isApp {
					reply.Bindings = slices.DeleteFunc(reply.Bindings, func(b registry.Binding) bool { return !slices.Contains(principal.Policy.Allowed, b.AgentID) })
				}
				writeWorkbenchList(w, reply.Bindings)
			case "get":
				w.Header().Set("ETag", strconv.Quote(strconv.Itoa(reply.Snapshot.Version.Version)))
				writeJSON(w, 200, reply.Snapshot)
			case "create":
				writeJSON(w, 201, reply.Snapshot)
			case "publish":
				w.Header().Set("ETag", strconv.Quote(strconv.Itoa(reply.Version.Version)))
				writeJSON(w, 201, reply.Version)
			case "install":
				writeJSON(w, 200, reply.Binding)
			case "session":
				writeJSON(w, 201, reply.Session)
			}
		}))
	}
}

// The studio sends the strong ETag returned by GET. An omitted precondition
// lets an owner explicitly replace the current policy without a prior read.
func publicationRevision(tags []string) (int, error) {
	if len(tags) == 0 {
		return 0, nil
	}
	if len(tags) != 1 {
		return 0, api.ErrInvalid
	}
	value, err := strconv.Unquote(tags[0])
	if err != nil {
		return 0, api.ErrInvalid
	}
	revision, err := strconv.Atoi(value)
	if err != nil || revision < 1 || tags[0] != strconv.Quote(strconv.Itoa(revision)) {
		return 0, api.ErrInvalid
	}
	return revision, nil
}

func agentMessageSession(o api.Scope, agentID, key string) string {
	raw, _ := json.Marshal([5]string{"lamp/agent-message/v1", o.TenantID, o.UserID, agentID, key})
	h := sha256.Sum256(raw)
	h[6] = h[6]&15 | 0x80
	h[8] = h[8]&63 | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", h[:4], h[4:6], h[6:8], h[8:10], h[10:16])
}

func (s *service) agentMessage(w http.ResponseWriter, r *http.Request, owner api.Scope) {
	q := workbenchRequest{Owner: owner, AgentID: r.PathValue("agent_id"), Action: "submit.agent"}
	if !api.ValidAgentID(q.AgentID) {
		fail(w, api.ErrInvalid)
		return
	}
	if err := readWorkbenchTurn(w, r, &q); err != nil {
		fail(w, err)
		return
	}
	reply, err := s.workbench(r.Context(), q)
	if err != nil {
		workbenchError(w, err)
		return
	}
	if reply.Run == nil {
		callProblem(w, 502, "runtime_unavailable")
		return
	}
	writeJSON(w, 202, map[string]string{"run_id": reply.Run.ID, "session_id": reply.Run.SessionID, "stream_url": "/v1/sessions/" + url.PathEscape(reply.Run.SessionID) + "/stream"})
}

func (s *service) agentControl(ctx context.Context, q agentRequest) (agentReply, error) {
	if s.brain == nil || s.roles.Harness {
		return s.localAgentControl(ctx, q)
	}
	return s.brain.agentControl(ctx, "Agents", q)
}

func (b *brainClient) agentControl(ctx context.Context, method string, q agentRequest) (agentReply, error) {
	var out agentReply
	ctx, stop := context.WithTimeout(ctx, 30*time.Second)
	defer stop()
	resp, err := b.post(ctx, method, q)
	if err != nil {
		return out, err
	}
	defer resp.Close()
	err = json.NewDecoder(io.LimitReader(resp, 16<<20)).Decode(&out)
	return out, err
}

func (s *service) rpcAgents(w http.ResponseWriter, r *http.Request) {
	var q agentRequest
	if decodeCallJSON(http.MaxBytesReader(w, r.Body, 512<<10), &q) != nil {
		fail(w, api.ErrInvalid)
		return
	}
	if r.PathValue("method") == "ReadAgentSpec" && q.Action != "get" && q.Action != "resolve" && q.Action != "resolve.session" && q.Action != "route.new" {
		fail(w, api.ErrForbidden)
		return
	}
	reply, err := s.localAgentControl(r.Context(), q)
	if err != nil {
		workbenchError(w, err)
		return
	}
	writeJSON(w, 200, reply)
}

func (s *service) localAgentControl(ctx context.Context, q agentRequest) (out agentReply, err error) {
	if err = q.Owner.Validate(); err != nil {
		return
	}
	role := "viewer"
	switch q.Action {
	case "create", "publish", "install", "session", "route.new", "skills.import":
		role = "member"
	}
	bound, err := s.checkOrgRole(ctx, q.Owner, role)
	if err != nil {
		return out, err
	}
	if q.Action == "skills.list" {
		if strings.HasPrefix(q.Owner.TenantID, "app.") {
			return out, api.ErrForbidden
		}
		out.ImportedList, err = s.importedSkills.list(ctx, q.Owner)
		return out, err
	}
	if q.Action == "skills.import" {
		if strings.HasPrefix(q.Owner.TenantID, "app.") || q.Import == nil {
			return out, api.ErrForbidden
		}
		out.Imported, err = s.registerImportedSkill(ctx, q.Owner, *q.Import)
		return out, err
	}
	bindingID := q.ID
	if q.Action == "create" {
		bindingID = q.Create.ID
	}
	if api.IsSystemAgentID(bindingID) {
		switch q.Action {
		case "create", "publish", "install", "session":
			return out, api.ErrForbidden
		}
	}
	if bindingID != "" && !(q.Action == "resolve.session" && api.IsSystemAgentID(bindingID)) {
		if err = s.authorizeAppAgent(ctx, q.Owner, bindingID); err != nil {
			return
		}
	}
	if s.agents == nil || s.repo == nil {
		return out, errWorkbenchUnavailable
	}
	if !bound {
		if _, _, err = s.repo.EnsureDot(ctx, q.Owner); err != nil {
			return
		}
	}
	switch q.Action {
	case "specialists":
		out.Specialists, err = s.specialistCards(ctx, q.Owner)
	case "list":
		out.Definitions, err = s.agents.List(ctx, q.Owner)
	case "get":
		out.Snapshot, err = s.agents.Get(ctx, q.Owner, q.ID, q.Version)
	case "resolve":
		out.Snapshot, err = s.agents.Resolve(ctx, q.Owner, q.ID, q.Version)
	case "resolve.session":
		// Authentication of the caller and agent grant alone cannot bind an
		// arbitrary session: check ownership and the recorded agent identity.
		room, lookupErr := s.repo.Get(ctx, q.Owner, q.SessionID)
		if errors.Is(lookupErr, store.ErrNotFound) {
			room, lookupErr = s.repo.GetArchivedTask(ctx, q.Owner, q.SessionID)
		}
		if lookupErr != nil {
			return out, lookupErr
		}
		if api.IsSystemAgentID(room.AgentID) {
			if e := s.authorizeSpecialistSession(ctx, room); e != nil {
				return out, e
			}
		}
		if room.AgentID != q.ID {
			return out, api.ErrForbidden
		}
		out.Snapshot, err = registry.ResolveSession(ctx, s.agents, q.Owner, q.ID, q.SessionID, q.Version)
	case "route.new":
		out.Snapshot, err = registry.RouteNewSession(ctx, s.agents, q.Owner, q.ID, q.SessionID)
	case "bindings":
		out.Bindings, err = s.agents.Bindings(ctx, q.Owner)
	case "install":
		out.Binding, err = s.agents.Install(ctx, q.Owner, q.ID, q.Install)
	case "session":
		session, e := s.repo.OpenAgentSession(ctx, q.Owner, q.ID, q.Title)
		err = e
		if e == nil {
			out.Session = sessionJSON(session)
		}
	case "create", "publish":
		v := q.Blueprint
		if q.Action == "create" {
			v = q.Create.Version
		}
		if v.AgentID != "" || v.Version != 0 || !v.CreatedAt.IsZero() {
			return out, api.ErrInvalid
		}
		if err := s.validateRemotePublication(q.Owner, bindingID, v.RemoteTools); err != nil {
			return out, err
		}
		if err := s.checkPublishedToolNames(ctx, q.Owner, bindingID, v.RemoteTools); err != nil {
			return out, err
		}
		if len(v.MountedSkills) > 0 {
			if s.skillCatalog == nil {
				return out, errWorkbenchUnavailable
			}
			pinned, pinErr := s.skillCatalog.PinnedFor(ctx, q.Owner, v.MountedSkills, v.SandboxPolicy)
			if pinErr != nil {
				return out, fmt.Errorf("%w: invalid skill mount", api.ErrInvalid)
			}
			// Knowing a CAS address conveys no approval. Only the fenced
			// evolution rollout may introduce a workflow. Ordinary publishing
			// can keep an active mount, with a revision check against rollback.
			var current *registry.Version
			for _, mount := range v.MountedSkills {
				entries := pinned.Catalog([]string{mount.SkillName})
				if len(entries) != 1 {
					return out, api.ErrInvalid
				}
				if entries[0].SkillKind != browserflow.Kind {
					continue
				}
				if q.Action != "publish" {
					return out, api.ErrUnauthorizedForAgent
				}
				if current == nil {
					snap, e := s.agents.Get(ctx, q.Owner, q.ID, q.Version)
					if e != nil {
						return out, e
					}
					current = &snap.Version
					q.Version = current.Version
				}
				if !slices.Contains(current.MountedSkills, mount) {
					return out, api.ErrUnauthorizedForAgent
				}
			}
		}
		if q.Action == "create" {
			d := registry.Definition{ID: q.Create.ID, Visibility: q.Create.Visibility, Archetype: q.Create.Archetype}
			out.Snapshot, err = s.agents.Create(ctx, q.Owner, d, v)
		} else if q.Version > 0 {
			out.Version, err = s.agents.Publish(ctx, q.Owner, q.ID, v, q.Version)
		} else {
			out.Version, err = s.agents.Publish(ctx, q.Owner, q.ID, v)
		}
	default:
		return out, api.ErrInvalid
	}
	if errors.Is(err, registry.ErrNotFound) {
		err = store.ErrNotFound
	}
	return
}

type remoteAgentRegistry struct{ brain *brainClient }

func (r remoteAgentRegistry) lookup(ctx context.Context, o api.Scope, id string, v int, action, sessionID string) (registry.Snapshot, error) {
	out, err := r.brain.agentControl(ctx, "ReadAgentSpec", agentRequest{Action: action, Owner: o, ID: id, Version: v, SessionID: sessionID})
	if errors.Is(err, store.ErrNotFound) {
		err = registry.ErrNotFound
	}
	explicit, pin, bad := api.ParseAgentReference(id)
	if err == nil && (bad != nil || out.Snapshot.Definition.ID != explicit || out.Snapshot.Version.AgentID != explicit || pin != 0 && out.Snapshot.Version.Version != pin || v != 0 && out.Snapshot.Version.Version != v) {
		err = api.ErrForbidden
	}
	return out.Snapshot, err
}
func (r remoteAgentRegistry) Get(ctx context.Context, o api.Scope, id string, v int) (registry.Snapshot, error) {
	return r.lookup(ctx, o, id, v, "get", "")
}
func (r remoteAgentRegistry) Resolve(ctx context.Context, o api.Scope, id string, v int) (registry.Snapshot, error) {
	return r.lookup(ctx, o, id, v, "resolve", "")
}

func (r remoteAgentRegistry) ResolveSession(ctx context.Context, o api.Scope, id, session string, expected int) (registry.Snapshot, error) {
	return r.lookup(ctx, o, id, expected, "resolve.session", session)
}
func (r remoteAgentRegistry) RouteNewSession(ctx context.Context, o api.Scope, id, session string) (registry.Snapshot, error) {
	return r.lookup(ctx, o, id, 0, "route.new", session)
}

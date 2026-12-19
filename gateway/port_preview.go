package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"

	"github.com/coder/websocket"
	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/gateway/preview"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

// The wildcard origin has no app credential. Reauthorize the signed participant
// against the run and its visible room trigger whenever the ticket is used.
func (s *service) previewOwner(ctx context.Context, q workbenchRequest) (workbenchReply, error) {
	var out workbenchReply
	appID, business := strings.CutPrefix(q.Owner.TenantID, "app.")
	actor := api.Participant{ActorID: q.ActorID, DisplayName: q.ActorID, ActorType: q.ActorType}
	if actor.ActorType == "" {
		actor.ActorType = "HUMAN"
	}
	if !business || actor.Validate() != nil || s.repo == nil || s.runs == nil {
		return out, api.ErrForbidden
	}
	run, err := s.runs.GetRun(ctx, q.Owner, q.ID)
	if err != nil {
		return out, err
	}
	if !run.InitiatedBy(actor) {
		return out, api.ErrForbidden
	}
	room, err := s.repo.Get(ctx, q.Owner, run.SessionID)
	if err != nil {
		return out, err
	}
	if room.AppID != appID {
		return out, api.ErrForbidden
	}
	if room.ExternalSessionKey != "" {
		if run.OriginEventSeq == 0 || run.TriggerExternalMessageID == "" {
			return out, api.ErrForbidden
		}
		events, err := s.repo.History(ctx, q.Owner, room.ID, run.OriginEventSeq-1, 1)
		if err != nil {
			return out, err
		}
		if len(events) != 1 {
			return out, api.ErrForbidden
		}
		trigger := events[0]
		if trigger.Seq != run.OriginEventSeq || trigger.SourceSessionID != "" || trigger.ExternalMessageID != run.TriggerExternalMessageID || trigger.Role != api.User ||
			trigger.Participant == nil || trigger.Participant.ActorID != actor.ActorID || trigger.Participant.ActorType != actor.ActorType {
			return out, api.ErrForbidden
		}
	} else if err = store.AuthorizeSessionParticipant(api.WithInitiatingParticipant(ctx, actor), s.repo, room); err != nil {
		return out, err
	}
	info := sessionJSON(room)
	out.Session = &info
	return out, nil
}

func (s *service) initPreview() error {
	raw := s.config.PreviewBaseURL
	if raw == "" {
		_, p, _ := net.SplitHostPort(s.config.Listen)
		if p == "" || p == "0" {
			p = "8080"
		}
		raw = "http://preview.localhost:" + p
	}
	base, err := preview.ParseBase(raw)
	if err != nil {
		return err
	}
	h := &preview.Host{Streams: s.streams, Base: base, Signer: s.access.userAuthority, Authorize: s.previewContext, Dial: s.dialPreview}
	h.ReportPanic = func(_ context.Context, id string, frames []runtime.Frame) {
		telemetry.ReportPanic(context.Background(), id, frames)
	}
	if origin := s.config.WorkbenchOrigin; origin != "" {
		frame, e := browserOrigin(origin)
		if e != nil || strings.ContainsAny(frame, ";,'\"") {
			return errors.New("invalid preview frame origin")
		}
		h.FrameOrigins = []string{frame}
	} else if base.Hostname() == "preview.localhost" {
		h.FrameOrigins = []string{"http://localhost:3000", "http://127.0.0.1:3000"}
	}
	if (s.hands != nil && s.hands.signed || s.edgeRouter != nil) && h.Signer != nil {
		if s.cache == nil && s.config.Storage.Driver != "memory" && s.useSharedCache(os.Getenv) {
			if err = s.connectCache(os.Getenv); err != nil {
				return err
			}
		}
		if s.cache != nil {
			h.Tickets = preview.RedisTickets{Client: s.cache}
		} else {
			h.Tickets = &preview.MemoryTickets{}
		}
	}
	s.preview = h
	return nil
}

func (s *service) previewContext(ctx context.Context, c identity.Claims) (context.Context, error) {
	owner := c.Owner()
	if err := s.guardOrgRole(ctx, owner, "member"); err != nil {
		return nil, err
	}
	if c.EdgeDevice != "" || c.EdgeMount != "" {
		return s.edgePreviewContext(ctx, c)
	}
	if s.hands == nil || !s.hands.signed || c.PreviewSandbox != hands.OwnerKey(owner) {
		return nil, api.ErrForbidden
	}
	if app, ok := strings.CutPrefix(owner.TenantID, "app."); ok {
		policy, e := s.lookupApp(ctx, appLookup{ID: app})
		if e != nil || !slices.Contains(policy.Allowed, c.AgentID) {
			return nil, api.ErrForbidden
		}
		run, err := s.workbench(ctx, workbenchRequest{Action: "preview.owner", Owner: owner, ID: c.PreviewRunID, ActorID: c.ActorID, ActorType: c.ActorType})
		if err != nil || run.Session == nil || run.Session.ID != c.SessionID || run.Session.AgentID != c.AgentID {
			return nil, api.ErrForbidden
		}
	}
	bound, e := s.userComputerContext(ctx, owner, c.SessionID, hands.PreviewScope)
	if e != nil {
		return nil, e
	}
	session, e := executionSession(bound, owner, c.SessionID)
	if e != nil || session.AgentID != c.AgentID || session.AgentVersion != c.AgentVersion {
		return nil, api.ErrForbidden
	}
	return bound, nil
}

func (s *service) dialPreview(ctx context.Context, c identity.Claims) (net.Conn, error) {
	if c.EdgeDevice != "" || c.EdgeMount != "" {
		return s.dialEdgePreview(ctx, c)
	}
	client, err := s.hands.forOwner(c.Owner())
	if err != nil {
		return nil, err
	}
	endpoint, headers, err := client.PreviewEndpoint(ctx, c.Owner(), c.SessionID, c.PreviewSandbox, c.PreviewPort)
	if err != nil {
		return nil, err
	}
	hc := *s.hands.streamHTTP
	hc.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	conn, resp, err := websocket.Dial(ctx, endpoint, &websocket.DialOptions{HTTPClient: &hc, HTTPHeader: headers, Subprotocols: []string{"binary"}})
	if err != nil {
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		return nil, errors.New("preview endpoint unavailable")
	}
	if conn.Subprotocol() != "binary" {
		_ = conn.CloseNow()
		return nil, errors.New("invalid preview tunnel")
	}
	return websocket.NetConn(ctx, conn, websocket.MessageBinary), nil
}

func (s *service) openPreview(w http.ResponseWriter, r *http.Request, owner api.Scope) {
	sid, rid, ref := r.PathValue("session_id"), r.PathValue("run_id"), r.PathValue("preview_id")
	seq, err := strconv.ParseUint(ref, 10, 64)
	if err != nil || seq == 0 || strconv.FormatUint(seq, 10) != ref || !hands.ValidSessionID(sid) || !hands.ValidSessionID(rid) {
		fail(w, api.ErrInvalid)
		return
	}
	if s.preview.Tickets == nil {
		fail(w, api.ErrForbidden)
		return
	}
	ctx := r.Context()
	page, err := s.workbench(ctx, workbenchRequest{Action: "stream", Owner: owner, ID: sid, After: seq - 1, Limit: 1})
	if err != nil {
		workbenchError(w, err)
		return
	}
	if len(page.Events) != 1 || page.Events[0].Seq != seq || page.Events[0].RunID != rid || page.Events[0].Type != "agent.preview.ready" {
		http.NotFound(w, r)
		return
	}
	grant := identity.PreviewGrant{Owner: owner, SessionID: sid, RunID: rid}
	if p, ok := appCaller(ctx); ok {
		grant.ActorID, grant.ActorType = p.Actor, p.ActorType
		if grant.ActorType == "" {
			grant.ActorType = "HUMAN"
		}
		run, e := s.workbench(ctx, workbenchRequest{Action: "preview.owner", Owner: owner, ID: rid})
		if e != nil {
			workbenchError(w, e)
			return
		}
		if run.Session == nil || run.Session.ID != sid {
			fail(w, api.ErrForbidden)
			return
		}
	}
	var entry struct {
		AgentID      string `json:"agent_id"`
		AgentVersion int    `json:"agent_version"`
		Port         int    `json:"port"`
		SandboxID    string `json:"sandbox_id"`
		Visibility   string `json:"visibility"`
		DeviceID     string `json:"device_id"`
		MountID      string `json:"mount_id"`
	}
	if json.Unmarshal(page.Events[0].Data, &entry) != nil || !hands.ValidPreviewPort(entry.Port) || entry.Visibility != "private" || entry.SandboxID != hands.OwnerKey(owner) {
		fail(w, api.ErrForbidden)
		return
	}
	var bound context.Context
	grant.AgentID, grant.AgentVersion, grant.Port = entry.AgentID, entry.AgentVersion, entry.Port
	if entry.DeviceID != "" || entry.MountID != "" {
		if s.edgeRegistry == nil {
			fail(w, api.ErrForbidden)
			return
		}
		device, e := s.edgeRegistry.DeviceIdentity(ctx, entry.DeviceID)
		if e != nil || device.Owner != owner || device.MountID != entry.MountID || device.ConnectionID == "" {
			fail(w, api.ErrForbidden)
			return
		}
		grant.DeviceID, grant.MountID = entry.DeviceID, entry.MountID
		grant.Generation = device.ConnectionID
		grant.BindingRevision, e = s.edgeRegistry.BindingRevision(ctx, owner, sid, edge.Target{DeviceID: entry.DeviceID, MountID: entry.MountID})
		if e != nil {
			fail(w, api.ErrForbidden)
			return
		}
		bound, err = s.edgePreviewContext(ctx, identity.Claims{TenantID: owner.TenantID, Subject: owner.UserID, SessionID: sid, PreviewRunID: rid, AgentID: entry.AgentID, AgentVersion: entry.AgentVersion, PreviewPort: entry.Port, EdgeDevice: entry.DeviceID, EdgeMount: entry.MountID, EdgeGeneration: device.ConnectionID, EdgeBindingRevision: grant.BindingRevision})
	} else if s.hands != nil && s.hands.signed {
		grant.SandboxID = entry.SandboxID
		bound, err = s.userComputerContext(ctx, owner, sid, hands.PreviewScope)
	} else {
		err = api.ErrForbidden
	}
	if err != nil {
		fail(w, err)
		return
	}
	session, err := executionSession(bound, owner, sid)
	if err != nil {
		fail(w, err)
		return
	}
	if entry.AgentID != session.AgentID || entry.AgentVersion != session.AgentVersion {
		fail(w, api.ErrForbidden)
		return
	}
	url, exp, err := s.preview.Issue(ctx, grant)
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"url": url, "expires_at": exp})
}

package gateway

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/coder/websocket"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/pkg/admission"
)

const desktopTicketProtocol = "lamp.desktop.ticket."

type desktopTicket struct {
	SessionID    string    `json:"session_id"`
	AgentID      string    `json:"agent_id"`
	AgentVersion int       `json:"agent_version"`
	Owner        api.Scope `json:"owner"`
	Lease        string    `json:"lease"`
	Mode         string    `json:"mode"`
	Expires      int64     `json:"exp"`
}

func (a *access) signDesktop(t desktopTicket) (string, error) {
	if !liveTicketOwner(t.Owner) {
		return "", api.ErrForbidden
	}
	if len(a.signingKey) == 0 {
		return "", errors.New("missing desktop ticket signer")
	}
	raw, err := json.Marshal(t)
	if err != nil {
		return "", err
	}
	payload := base64.RawURLEncoding.EncodeToString(raw)
	mac := hmac.New(sha256.New, a.signingKey)
	_, _ = mac.Write([]byte("lamp.desktop.v1." + payload))
	return payload + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil)), nil
}

func (a *access) verifyDesktopTicket(protocols []string, lease string, now time.Time) (desktopTicket, bool) {
	var token string
	var binary bool
	for _, header := range protocols {
		for _, part := range strings.Split(header, ",") {
			p := strings.TrimSpace(part)
			if p == "binary" {
				binary = true
			}
			if v, ok := strings.CutPrefix(p, desktopTicketProtocol); ok {
				if token != "" || v == "" {
					return desktopTicket{}, false
				}
				token = v
			}
		}
	}
	if !binary || token == "" || len(token) > 4096 || len(a.signingKey) == 0 {
		return desktopTicket{}, false
	}
	raw, sig, ok := strings.Cut(token, ".")
	if !ok {
		return desktopTicket{}, false
	}
	mac := hmac.New(sha256.New, a.signingKey)
	_, _ = mac.Write([]byte("lamp.desktop.v1." + raw))
	proof, err := base64.RawURLEncoding.DecodeString(sig)
	if err != nil || !hmac.Equal(proof, mac.Sum(nil)) {
		return desktopTicket{}, false
	}
	data, err := base64.RawURLEncoding.DecodeString(raw)
	var t desktopTicket
	if err != nil || decodeCallJSON(bytes.NewReader(data), &t) != nil || !liveTicketOwner(t.Owner) || !hands.ValidSessionID(t.SessionID) || !api.ValidAgentID(t.AgentID) || t.AgentVersion < 1 || t.Lease != lease || t.Expires <= now.Unix() || (t.Mode != "view" && t.Mode != "takeover") {
		return desktopTicket{}, false
	}
	return t, true
}

func (s *service) mountHands(mux *http.ServeMux) {
	if s.hands == nil {
		return
	}
	action := func(name string) http.HandlerFunc {
		return s.authenticated(func(w http.ResponseWriter, r *http.Request, owner api.Scope) {
			s.desktopAction(w, r, owner, name)
		})
	}
	mux.HandleFunc("GET /v1/me/computer", action("status"))
	mux.HandleFunc("PUT /v1/me/computer", action("start"))
	for _, name := range []string{"start", "stop", "pause", "view", "takeover"} {
		mux.HandleFunc("POST /v1/me/computer/"+name, action(name))
	}
	mux.HandleFunc("DELETE /v1/me/computer/leases/{lease_id}", action("release"))
	mux.HandleFunc("GET /v1/me/computer/stream/{lease_id}", s.desktopSocket)
	const sessionComputer = agentAPIPrefix + "/sessions/{session_id}/computer"
	mux.HandleFunc("GET "+sessionComputer, action("status"))
	for _, name := range []string{"start", "stop", "pause", "view", "takeover"} {
		mux.HandleFunc("POST "+sessionComputer+"/"+name, action(name))
	}
	mux.HandleFunc("DELETE "+sessionComputer+"/leases/{lease_id}", action("release"))
}

func (s *service) desktopAction(w http.ResponseWriter, r *http.Request, owner api.Scope, action string) {
	w.Header().Set("Cache-Control", "no-store")
	if (action == "view" || action == "takeover") && len(s.access.signingKey) == 0 {
		callProblem(w, http.StatusServiceUnavailable, "desktop_signing_unavailable")
		return
	}
	query, err := url.ParseQuery(r.URL.RawQuery)
	sessionID := r.PathValue("session_id")
	if err != nil || len(query["session_id"]) > 1 || (query.Has("session_id") && !hands.ValidSessionID(query.Get("session_id"))) || (sessionID != "" && (!hands.ValidSessionID(sessionID) || (query.Has("session_id") && query.Get("session_id") != sessionID))) {
		fail(w, api.ErrInvalid)
		return
	}
	if sessionID == "" {
		sessionID = query.Get("session_id")
	}
	scope, _ := hands.DesktopPermission(action)
	ctx, err := s.userComputerContext(r.Context(), owner, sessionID, scope)
	if err != nil {
		fail(w, err)
		return
	}
	res, err := s.hands.desktop(ctx, owner, hands.DesktopRequest{Action: action, LeaseID: r.PathValue("lease_id")})
	if err != nil {
		fail(w, err)
		return
	}
	if action == "release" {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if action != "view" && action != "takeover" {
		reply := map[string]any{"id": res.SandboxID, "state": res.State}
		if action == "status" {
			reply["active_lease_count"] = res.ActiveLeaseCount
		}
		writeJSON(w, http.StatusOK, reply)
		return
	}
	now := time.Now()
	expires := now.Add(ticketLifetime)
	if res.LeaseID == "" || !res.ExpiresAt.After(now) {
		callProblem(w, http.StatusBadGateway, "invalid_desktop_lease")
		return
	}
	if res.ExpiresAt.Before(expires) {
		expires = res.ExpiresAt
	}
	session, err := executionSession(ctx, owner, sessionID)
	if err != nil {
		fail(w, err)
		return
	}
	ticket, err := s.access.signDesktop(desktopTicket{
		Owner: owner, Lease: res.LeaseID, Mode: action, Expires: expires.Unix(),
		SessionID: session.ID, AgentID: session.AgentID, AgentVersion: session.AgentVersion,
	})
	if err != nil {
		callProblem(w, http.StatusServiceUnavailable, "desktop_signing_unavailable")
		return
	}
	writeJSON(w, http.StatusOK, struct {
		URL             string    `json:"url"`
		LeaseID         string    `json:"lease_id"`
		ExpiresAt       time.Time `json:"expires_at"`
		TicketExpiresAt time.Time `json:"ticket_expires_at"`
		Ticket          string    `json:"ticket"`
		Subprotocols    []string  `json:"subprotocols"`
	}{
		URL:             "/v1/me/computer/stream/" + url.PathEscape(res.LeaseID),
		LeaseID:         res.LeaseID,
		ExpiresAt:       res.ExpiresAt,
		TicketExpiresAt: expires,
		Ticket:          ticket,
		Subprotocols:    []string{"binary", desktopTicketProtocol + ticket},
	})
}

func (s *service) desktopSocket(w http.ResponseWriter, r *http.Request) {
	lease := r.PathValue("lease_id")
	ticket, ok := s.access.verifyDesktopTicket(r.Header.Values("Sec-WebSocket-Protocol"), lease, time.Now())
	if !ok {
		callProblem(w, http.StatusUnauthorized, "invalid_desktop_ticket")
		return
	}
	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil || len(query["session_id"]) > 1 || query.Has("session_id") && query.Get("session_id") != ticket.SessionID {
		fail(w, api.ErrForbidden)
		return
	}
	owner := ticket.Owner
	if err := s.guardOrgRole(r.Context(), owner, "member"); err != nil {
		fail(w, err)
		return
	}
	if !s.admit(w, r, owner) {
		return
	}
	client, err := s.hands.forOwner(owner)
	if err != nil {
		fail(w, err)
		return
	}
	scope, _ := hands.DesktopPermission("stream")
	authorize := func(ctx context.Context) (context.Context, error) {
		if err := s.guardOrgRole(ctx, owner, "member"); err != nil {
			return nil, err
		}
		bound, err := s.userComputerContext(ctx, owner, ticket.SessionID, scope)
		if err != nil {
			return nil, err
		}
		session, err := executionSession(bound, owner, ticket.SessionID)
		if err != nil || session.AgentID != ticket.AgentID || session.AgentVersion != ticket.AgentVersion {
			return nil, api.ErrUnauthorizedForAgent
		}
		return bound, nil
	}
	ctx, err := authorize(r.Context())
	if err != nil {
		fail(w, err)
		return
	}
	reservation := s.streams.AdmitHTTP(w, owner, admission.DesktopStream)
	if reservation == nil {
		return
	}
	defer reservation.Release()
	endpoint, headers, err := client.StreamEndpointForSessionContext(ctx, owner, ticket.SessionID, lease)
	if err != nil {
		fail(w, err)
		return
	}
	front, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		Subprotocols:   []string{"binary"},
		OriginPatterns: s.desktopOrigins(r),
	})
	if err != nil {
		return
	}
	defer front.CloseNow()
	dialCtx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	back, response, err := websocket.Dial(dialCtx, endpoint, &websocket.DialOptions{
		HTTPHeader:   headers,
		HTTPClient:   s.hands.streamHTTP,
		Subprotocols: []string{"binary"},
	})
	cancel()
	if err != nil {
		if response != nil && response.Body != nil {
			_ = response.Body.Close()
		}
		_ = front.Close(websocket.StatusPolicyViolation, "desktop stream unavailable")
		return
	}
	defer back.CloseNow()
	if back.Subprotocol() != "binary" {
		_ = front.Close(websocket.StatusProtocolError, "invalid desktop protocol")
		return
	}
	if ticket.Mode == "takeover" {
		// Fence takeover before the first client frame and until both relay
		// directions have stopped. View-only streams leave cached reads alone.
		finish, err := s.beginComputerMutation(ctx, owner, newUUID())
		if err != nil {
			_ = front.Close(websocket.StatusPolicyViolation, "desktop control unavailable")
			return
		}
		defer finish()
	}
	relayDesktop(r.Context(), front, back, func(ctx context.Context) bool { _, err := authorize(ctx); return err == nil })
}

func relayDesktop(ctx context.Context, a, b *websocket.Conn, current func(context.Context) bool) {
	a.SetReadLimit(4 << 20)
	b.SetReadLimit(4 << 20)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan struct{}, 3)
	go func() {
		defer func() { done <- struct{}{} }()
		t := time.NewTicker(2 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				if !current(ctx) {
					return
				}
			}
		}
	}()
	copyFrames := func(dst, src *websocket.Conn) {
		defer func() { done <- struct{}{} }()
		for {
			kind, data, err := src.Read(ctx)
			if err != nil || kind != websocket.MessageBinary {
				return
			}
			if src == a && !current(ctx) {
				return
			}
			write, stop := context.WithTimeout(ctx, 5*time.Second)
			err = dst.Write(write, kind, data)
			stop()
			if err != nil {
				return
			}
		}
	}
	go copyFrames(a, b)
	go copyFrames(b, a)
	<-done
	cancel()
	_ = a.CloseNow()
	_ = b.CloseNow()
	<-done
	<-done
}

package gateway

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/coder/websocket"
	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/calls"
	"github.com/lamp-agent/lampos/gateway/internalrpc"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/admission"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/realtime"
)

const (
	callProtocol     = "lamp.v1"
	ticketPrefix     = "lamp.ticket."
	ticketLifetime   = realtime.JoinWindow
	liveKitStartPath = calls.LiveKitStartPath
)

type LiveKitConfig = calls.LiveKitConfig
type callTicket = calls.Ticket

type callAccess struct {
	CallID          string             `json:"call_id"`
	Token           string             `json:"token"`
	SignalingURL    string             `json:"signaling_url"`
	ExpiresAt       time.Time          `json:"expires_at"`
	Transport       string             `json:"transport,omitempty"`
	SyncCallContext *bool              `json:"sync_call_context,omitempty"`
	LiveKit         *calls.LiveKitRoom `json:"livekit,omitempty"`
}

func callProblem(w http.ResponseWriter, status int, code string) {
	fault.WriteHTTP(w, fault.HTTP(status, code, nil))
}

func decodeCallJSON(r io.Reader, dst any) error {
	return internalrpc.DecodeStrict(r, dst)
}

func callAddress(base, id string) (string, error) {
	path := "/v1/realtime/calls/" + id
	if base == "" {
		return path, nil
	}
	u, err := url.Parse(base)
	if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return "", api.ErrInvalid
	}
	switch u.Scheme {
	case "https":
		u.Scheme = "wss"
	case "http":
		u.Scheme = "ws"
	case "wss", "ws":
	default:
		return "", api.ErrInvalid
	}
	u.Path = strings.TrimRight(u.Path, "/") + path
	return u.String(), nil
}

// callToken receives only the authenticated owner supplied by the REST middleware.
func (s *service) callToken(w http.ResponseWriter, r *http.Request, owner api.Scope) {
	s.issueCall(w, r, owner, false)
}

func (s *service) createCall(w http.ResponseWriter, r *http.Request, owner api.Scope) {
	s.issueCall(w, r, owner, true)
}

func (s *service) issueCall(w http.ResponseWriter, r *http.Request, owner api.Scope, managed bool) {
	var req struct {
		Mode        providers.CallMode `json:"mode"`
		Transport   string             `json:"transport"`
		Sync        *bool              `json:"sync_call_context"`
		BinaryAudio bool               `json:"binary_audio"`
	}
	if err := decodeCallJSON(http.MaxBytesReader(w, r.Body, 4096), &req); err != nil || (req.Mode != providers.Voice && req.Mode != providers.Video) {
		callProblem(w, http.StatusBadRequest, "invalid_call_mode")
		return
	}
	if req.Transport == "" {
		req.Transport = "websocket"
	}
	if req.Transport != "websocket" && req.Transport != "livekit" && req.Transport != "auto" {
		callProblem(w, 400, "invalid_call_transport")
		return
	}
	if !managed && (req.Transport != "websocket" || req.Sync != nil || req.BinaryAudio) {
		fail(w, api.ErrInvalid)
		return
	}
	auto := req.Transport == "auto"
	if auto {
		req.Transport = "websocket"
		if s.hasLiveKit() {
			req.Transport = "livekit"
		}
	}
	if req.Transport == "livekit" && !s.hasLiveKit() {
		callProblem(w, 503, "livekit_unavailable")
		return
	}
	_, primary, err := s.control().EnsureDot(r.Context(), owner)
	if err != nil || primary.Owner != owner || primary.Kind != harness.Primary || primary.ID == "" {
		callProblem(w, http.StatusServiceUnavailable, "session_unavailable")
		return
	}
	syncCall := s.config.SyncCallContext
	if req.Sync != nil {
		syncCall = *req.Sync
	}
	grant, status, code := s.prepareCall(r.Context(), primary, req.Mode, req.Transport, managed, syncCall, req.BinaryAudio)
	if auto && code == "livekit_unavailable" {
		grant, status, code = s.prepareCall(r.Context(), primary, req.Mode, "websocket", managed, syncCall, req.BinaryAudio)
	}
	if code != "" {
		callProblem(w, status, code)
		return
	}
	writeJSON(w, http.StatusCreated, grant)
}

func (s *service) prepareCall(ctx context.Context, primary harness.Session, mode providers.CallMode, transport string, managed, syncCall, binaryAudio bool) (callAccess, int, string) {
	if transport == "websocket" && managed && !s.roles.Realtime && s.config.RealtimeURL == "" && s.config.RealtimePublicURL == "" {
		return callAccess{}, 503, "realtime_unavailable"
	}
	owner, id := primary.Owner, newUUID()
	now := time.Now()
	active := now.Add(realtime.MaxCallDuration)
	if auth := authorizationDeadline(ctx); !auth.IsZero() && auth.Before(active) {
		active = auth
	}
	expires := minTime(now.Add(ticketLifetime), active).UTC().Truncate(time.Second)
	if !expires.After(now) {
		return callAccess{}, 401, "authorization_expired"
	}
	base := s.config.RealtimePublicURL
	if managed && (s.config.RealtimeURL != "" || s.roles.Realtime) {
		base = ""
	}
	address, err := callAddress(base, id)
	if err != nil {
		return callAccess{}, 503, "signaling_unavailable"
	}
	ticket := callTicket{Owner: owner, SessionID: primary.ID, CallID: id, Vision: mode == providers.Video, Expires: expires.Unix(), Managed: managed, BinaryAudio: binaryAudio, LiveKit: transport == "livekit", ActiveUntil: active.UnixMilli()}
	if managed {
		ticket.Sync = &syncCall
		address += "/ws"
	}
	token, err := s.access.issue(ticket)
	if err != nil {
		return callAccess{}, 503, "signing_unavailable"
	}
	grant := callAccess{CallID: id, Token: token, SignalingURL: address, ExpiresAt: expires}
	if managed {
		room := realtime.Room{ID: id, Owner: owner, DotID: primary.DotID, PrimarySessionID: primary.ID, Mode: mode}
		if err := s.callRooms.Create(ctx, room, transport); err != nil {
			return callAccess{}, 503, "call_registry_unavailable"
		}
		grant.Transport = transport
		grant.SyncCallContext = &syncCall
		if ticket.LiveKit {
			room, err := s.startLiveKit(ctx, ticket, token)
			if err != nil {
				calls.LeaveRoom(&s.callRooms, ticket)
				return callAccess{}, 503, "livekit_unavailable"
			}
			grant.LiveKit = &room
			grant.SignalingURL = room.URL
			grant.Token = room.Token
		}
	}
	return grant, 0, ""
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

func presentedCallTicket(h http.Header) (string, bool) {
	var ticket string
	var protocol bool
	for _, header := range h.Values("Sec-WebSocket-Protocol") {
		for _, v := range strings.Split(header, ",") {
			v = strings.TrimSpace(v)
			if v == callProtocol {
				protocol = true
			}
			if value, ok := strings.CutPrefix(v, ticketPrefix); ok {
				if value == "" || ticket != "" {
					return "", false
				}
				ticket = value
			}
		}
	}
	auth := h.Values("Authorization")
	if len(auth) > 0 {
		if len(auth) != 1 || ticket != "" {
			return "", false
		}
		value, ok := strings.CutPrefix(auth[0], "Bearer ")
		return value, ok && value != ""
	}
	return ticket, protocol && ticket != ""
}

func (s *service) callSocket(w http.ResponseWriter, r *http.Request) {
	token, ok := presentedCallTicket(r.Header)
	if !ok {
		callProblem(w, http.StatusUnauthorized, "invalid_call_ticket")
		return
	}
	ticket, err := s.access.verify(token, r.PathValue("call_id"), time.Now())
	if err != nil || ticket.LiveKit || ticket.Managed != strings.HasSuffix(r.URL.Path, "/ws") {
		callProblem(w, http.StatusUnauthorized, "invalid_call_ticket")
		return
	}
	if err := s.guardOrgRole(r.Context(), ticket.Owner, "member"); err != nil {
		fail(w, err)
		return
	}
	if s.kernel == nil {
		callProblem(w, http.StatusServiceUnavailable, "realtime_unavailable")
		return
	}
	lease := s.streams.AdmitHTTP(w, ticket.Owner, admission.MediaStream)
	if lease == nil {
		return
	}
	defer lease.Release()
	if ticket.Managed {
		if err := s.callRooms.Ready(r.Context(), ticket.Owner, ticket.CallID); err != nil {
			if errors.Is(err, api.ErrConflict) || errors.Is(err, realtime.ErrRoomNotFound) {
				callProblem(w, 409, "call_unavailable")
			} else {
				callProblem(w, 503, "call_registry_unavailable")
			}
			return
		}
	}
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{callProtocol}, OriginPatterns: s.desktopOrigins(r)})
	if err != nil {
		return
	}
	mode := ticket.Mode()
	peer := calls.NewSocket(conn, mode, ticket.Managed, ticket.BinaryAudio)
	defer peer.Close()
	ctx, cancel := context.WithDeadline(r.Context(), ticket.ActiveDeadline())
	defer cancel()
	defer s.watchCallOrg(ctx, cancel, ticket.Owner)()
	if ticket.Managed {
		room := realtime.Room{ID: ticket.CallID, Owner: ticket.Owner, PrimarySessionID: ticket.SessionID, Mode: mode}
		if _, err := s.callRooms.Join(ctx, room); err != nil {
			_ = conn.Close(websocket.StatusPolicyViolation, "call unavailable")
			return
		}
		defer calls.LeaveRoom(&s.callRooms, ticket)
		defer calls.WatchRoom(ctx, cancel, &s.callRooms, ticket)()
	}
	if err := s.runCall(ctx, ticket, peer); err != nil {
		_ = peer.CloseWithError(err)
	}
}

func (s *service) runCall(ctx context.Context, ticket callTicket, peer providers.RealtimeSession) error {
	mode := ticket.Mode()
	syncCall := s.config.SyncCallContext
	if ticket.Sync != nil {
		syncCall = *ticket.Sync
	}
	pcm := providers.MediaFormat{MIME: "audio/pcm", SampleRateHz: 24000, Channels: 1}
	media := calls.NewMedia(ticket.Owner, ticket.SessionID, ticket.CallID, mode, syncCall, s.artifacts)
	if live, ok := peer.(*calls.LiveKitPeer); ok {
		live.BindVision(media)
	}
	session := harness.Session{Owner: ticket.Owner, ID: ticket.SessionID}
	media.WarmSpeech = realtime.NewSpeechWarmup(ctx, func(hint context.Context) {
		s.prewarmSpeech(hint, session)
	})
	request := engine.CallRequest{
		Owner: ticket.Owner, SessionID: ticket.SessionID, CallID: ticket.CallID,
		Mode: mode, SyncCallContext: syncCall, RealtimeSoftQuota: s.config.RealtimeSoftQuota,
		Media:   media,
		Options: providers.RealtimeOptions{AudioIn: pcm, AudioOut: pcm, ServerVAD: true, PlaybackACK: ticket.Managed},
	}
	driver := engine.StreamDriver{Harness: s.kernel}
	return driver.Run(ctx, request, peer)
}

func (s *service) endCall(w http.ResponseWriter, r *http.Request, owner api.Scope) {
	id := r.PathValue("call_id")
	if !validCallID(id) {
		fail(w, store.ErrNotFound)
		return
	}
	if err := s.callRooms.Leave(r.Context(), owner, id); err != nil {
		if errors.Is(err, realtime.ErrRoomNotFound) {
			fail(w, store.ErrNotFound)
		} else {
			callProblem(w, 503, "call_registry_unavailable")
		}
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func validCallID(id string) bool {
	if len(id) != 36 {
		return false
	}
	for i, b := range []byte(id) {
		if i == 8 || i == 13 || i == 18 || i == 23 {
			if b != '-' {
				return false
			}
			continue
		}
		if (b < '0' || b > '9') && (b < 'a' || b > 'f') {
			return false
		}
	}
	return true
}

func (s *service) hasLiveKit() bool {
	return s.liveKitCalls != nil || (s.config.LiveKit.URL != "" && s.config.RealtimeURL != "")
}

func (s *service) startLiveKit(ctx context.Context, ticket callTicket, token string) (calls.LiveKitRoom, error) {
	if s.liveKitCalls != nil {
		return s.attachLiveKit(ctx, ticket)
	}
	return calls.StartRemote(ctx, s.config.RealtimeURL, s.config.LiveKit.URL, ticket.CallID, token)
}

func (s *service) startLiveKitHTTP(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("call_id")
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || !validCallID(id) {
		callProblem(w, 401, "invalid_call_ticket")
		return
	}
	ticket, err := s.access.verify(token, id, time.Now())
	if err != nil || !ticket.LiveKit || !ticket.Managed || ticket.ActiveUntil <= time.Now().UnixMilli() {
		callProblem(w, 401, "invalid_call_ticket")
		return
	}
	if err := s.guardOrgRole(r.Context(), ticket.Owner, "member"); err != nil {
		fail(w, err)
		return
	}
	room, err := s.attachLiveKit(r.Context(), ticket)
	if err != nil {
		callProblem(w, 503, "livekit_unavailable")
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusCreated, room)
}

func (s *service) attachLiveKit(ctx context.Context, ticket callTicket) (calls.LiveKitRoom, error) {
	if s.liveKitCalls == nil || s.roomSigner == nil || s.kernel == nil {
		return calls.LiveKitRoom{}, api.ErrUnavailable
	}
	return s.liveKitCalls.Attach(ctx, calls.Session{
		Ticket: ticket, Rooms: &s.callRooms, Streams: s.streams, Signer: s.roomSigner,
		WatchOrg: s.watchCallOrg, Run: s.runCall,
	})
}

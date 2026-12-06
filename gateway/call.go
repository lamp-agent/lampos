package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/coder/websocket"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/pkg/admission"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/realtime"
)

const (
	callProtocol   = "lamp.v1"
	ticketPrefix   = "lamp.ticket."
	ticketLifetime = realtime.JoinWindow
	maxAudioBytes  = 48000 // One second of 24 kHz mono, signed little-endian PCM16.
	maxImageBytes  = 1 << 20
	maxSignalBytes = ((maxImageBytes+2)/3)*4 + 2048
)

type callAccess struct {
	CallID          string       `json:"call_id"`
	Token           string       `json:"token"`
	SignalingURL    string       `json:"signaling_url"`
	ExpiresAt       time.Time    `json:"expires_at"`
	Transport       string       `json:"transport,omitempty"`
	SyncCallContext *bool        `json:"sync_call_context,omitempty"`
	LiveKit         *liveKitRoom `json:"livekit,omitempty"`
}

func callProblem(w http.ResponseWriter, status int, code string) {
	fault.WriteHTTP(w, fault.HTTP(status, code, nil))
}

func decodeCallJSON(r io.Reader, dst any) error {
	d := json.NewDecoder(r)
	d.DisallowUnknownFields()
	if err := d.Decode(dst); err != nil {
		return err
	}
	if err := d.Decode(new(json.RawMessage)); err != io.EOF {
		return api.ErrInvalid
	}
	return nil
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
				s.leaveCallRoom(ticket)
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
	conn.SetReadLimit(maxSignalBytes)
	mode := ticket.callMode()
	peer := &callSocketPeer{conn: conn, mode: mode, managed: ticket.Managed, binaryAudio: ticket.BinaryAudio}
	defer peer.Close()
	ctx, cancel := context.WithDeadline(r.Context(), ticket.activeDeadline())
	defer cancel()
	defer s.watchCallOrg(ctx, cancel, ticket.Owner)()
	if ticket.Managed {
		room := realtime.Room{ID: ticket.CallID, Owner: ticket.Owner, PrimarySessionID: ticket.SessionID, Mode: mode}
		if _, err := s.callRooms.Join(ctx, room); err != nil {
			_ = conn.Close(websocket.StatusPolicyViolation, "call unavailable")
			return
		}
		defer s.leaveCallRoom(ticket)
		defer s.watchCallRoom(ctx, cancel, ticket)()
	}
	if err := s.runCall(ctx, ticket, peer); err != nil {
		_ = peer.CloseWithError(err)
	}
}

func (s *service) leaveCallRoom(ticket callTicket) {
	done, stop := context.WithTimeout(context.Background(), 2*time.Second)
	defer stop()
	_ = s.callRooms.Leave(done, ticket.Owner, ticket.CallID)
}

func (s *service) watchCallRoom(ctx context.Context, cancel context.CancelFunc, ticket callTicket) func() {
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.callRooms.Watch(ctx, cancel, ticket.Owner, ticket.CallID)
	}()
	return func() { cancel(); <-done }
}

func (t callTicket) callMode() providers.CallMode {
	if t.Vision {
		return providers.Video
	}
	return providers.Voice
}

func (t callTicket) activeDeadline() time.Time {
	now := time.Now()
	limit := now.Add(realtime.MaxCallDuration)
	if t.ActiveUntil > 0 {
		return now.Add(min(time.Until(time.UnixMilli(t.ActiveUntil)), realtime.MaxCallDuration))
	}
	return limit
}

func (s *service) runCall(ctx context.Context, ticket callTicket, peer providers.RealtimeSession) error {
	mode := ticket.callMode()
	syncCall := s.config.SyncCallContext
	if ticket.Sync != nil {
		syncCall = *ticket.Sync
	}
	pcm := providers.MediaFormat{MIME: "audio/pcm", SampleRateHz: 24000, Channels: 1}
	media := newCallMedia(ticket.Owner, ticket.SessionID, ticket.CallID, mode, syncCall, s.artifacts)
	session := harness.Session{Owner: ticket.Owner, ID: ticket.SessionID}
	media.warmSpeech = realtime.NewSpeechWarmup(ctx, func(hint context.Context) {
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

type inboundCallFrame struct {
	Type         providers.MediaKind `json:"type"`
	Data         []byte              `json:"data,omitempty"`
	MIME         string              `json:"mime,omitempty"`
	SampleRateHz int                 `json:"sample_rate_hz,omitempty"`
	Channels     int                 `json:"channels,omitempty"`
}

func parseCallFrame(raw []byte, mode providers.CallMode) (providers.RealtimeEvent, error) {
	var f inboundCallFrame
	if len(raw) > maxSignalBytes || !utf8.Valid(raw) || decodeCallJSON(bytes.NewReader(raw), &f) != nil {
		return providers.RealtimeEvent{}, api.ErrInvalid
	}
	return callMediaEvent(f, mode)
}

func callMediaEvent(f inboundCallFrame, mode providers.CallMode) (providers.RealtimeEvent, error) {
	var format providers.MediaFormat
	switch f.Type {
	case providers.AudioChunk:
		if len(f.Data) == 0 || len(f.Data) > maxAudioBytes || len(f.Data)%2 != 0 ||
			(f.MIME != "" && f.MIME != "audio/pcm" && f.MIME != "audio/pcm16") ||
			(f.SampleRateHz != 0 && f.SampleRateHz != 24000) || (f.Channels != 0 && f.Channels != 1) {
			return providers.RealtimeEvent{}, api.ErrInvalid
		}
		format = providers.MediaFormat{MIME: "audio/pcm", SampleRateHz: 24000, Channels: 1}
	case providers.VideoFrame, providers.ScreenFrame:
		if mode != providers.Video || len(f.Data) == 0 || len(f.Data) > maxImageBytes || f.SampleRateHz != 0 || f.Channels != 0 {
			return providers.RealtimeEvent{}, api.ErrInvalid
		}
		image, err := realtime.InspectVisionFrame(f.Data, f.MIME)
		if err != nil {
			return providers.RealtimeEvent{}, err
		}
		format = providers.MediaFormat{MIME: image.MIME()}
	case providers.Interrupt, providers.CommitAudio:
		if len(f.Data) != 0 || f.MIME != "" || f.SampleRateHz != 0 || f.Channels != 0 {
			return providers.RealtimeEvent{}, api.ErrInvalid
		}
	default:
		return providers.RealtimeEvent{}, api.ErrForbidden
	}
	return providers.RealtimeEvent{Kind: f.Type, Data: f.Data, Format: format}, nil
}

type outboundCallFrame struct {
	Type          providers.MediaKind `json:"type"`
	Data          []byte              `json:"data,omitempty"`
	MIME          string              `json:"mime,omitempty"`
	SampleRateHz  int                 `json:"sample_rate_hz,omitempty"`
	Channels      int                 `json:"channels,omitempty"`
	TurnID        string              `json:"turn_id,omitempty"`
	Role          api.Role            `json:"role,omitempty"`
	Text          string              `json:"text,omitempty"`
	Sequence      uint64              `json:"sequence,omitempty"`
	OffsetMS      int64               `json:"offset_ms,omitempty"`
	TaskSessionID string              `json:"task_session_id,omitempty"`
	Status        string              `json:"status,omitempty"`
	TTFAMs        *int64              `json:"ttfa_ms,omitempty"`
	Binary        bool                `json:"binary,omitempty"`
}

type callSocketPeer struct {
	conn                 *websocket.Conn
	mode                 providers.CallMode
	managed, binaryAudio bool
	writeMu              sync.Mutex
	closeOnce            sync.Once
	closeErr             error
}

func (p *callSocketPeer) Receive(ctx context.Context) (providers.RealtimeEvent, error) {
	kind, data, err := p.conn.Read(ctx)
	if err != nil {
		switch websocket.CloseStatus(err) {
		case websocket.StatusNormalClosure, websocket.StatusGoingAway:
			return providers.RealtimeEvent{}, io.EOF
		default:
			return providers.RealtimeEvent{}, err
		}
	}
	var event providers.RealtimeEvent
	if kind == websocket.MessageText && !p.managed {
		event, err = parseCallFrame(data, p.mode)
	} else if p.managed {
		event, err = p.receiveManaged(ctx, kind, data)
	} else {
		err = api.ErrInvalid
	}
	if err != nil {
		_ = p.CloseWithError(err)
	}
	return event, err
}

func (p *callSocketPeer) receiveManaged(ctx context.Context, kind websocket.MessageType, data []byte) (providers.RealtimeEvent, error) {
	if kind == websocket.MessageBinary {
		return callMediaEvent(inboundCallFrame{Type: providers.AudioChunk, Data: data}, p.mode)
	}
	var header struct {
		Type string `json:"type"`
	}
	if !utf8.Valid(data) || json.Unmarshal(data, &header) != nil {
		return providers.RealtimeEvent{}, api.ErrInvalid
	}
	switch header.Type {
	case "client.set_mode":
		var control struct {
			Type string
			Mode providers.CallMode
		}
		if decodeCallJSON(bytes.NewReader(data), &control) != nil || (control.Mode != providers.Video && control.Mode != providers.Voice) {
			return providers.RealtimeEvent{}, api.ErrInvalid
		}
		p.mode = control.Mode
		return providers.RealtimeEvent{Kind: providers.SetMode, Mode: control.Mode}, nil
	case "client.barge_in", "client.playback":
		var control struct {
			Type   string
			Turn   string `json:"turn_id"`
			Played *int64 `json:"played_audio_ms"`
		}
		if decodeCallJSON(bytes.NewReader(data), &control) != nil || control.Played == nil || *control.Played < 0 || *control.Played > realtime.MaxCallDuration.Milliseconds() || (control.Turn == "" && header.Type == "client.playback") || len(control.Turn) > 256 || strings.ContainsRune(control.Turn, 0) {
			return providers.RealtimeEvent{}, api.ErrInvalid
		}
		event := providers.RealtimeEvent{Kind: providers.Interrupt, TurnID: control.Turn, Offset: time.Duration(*control.Played) * time.Millisecond}
		if header.Type == "client.playback" {
			event.Kind = providers.PlaybackAck
		}
		return event, nil
	case "client.binary":
		// An explicit header distinguishes JPEG bytes from perfectly valid
		// PCM samples with the same leading bytes. It applies to one frame.
		var control struct {
			Type string
			Kind providers.MediaKind
			MIME string
		}
		if decodeCallJSON(bytes.NewReader(data), &control) != nil || p.mode != providers.Video || (control.Kind != providers.VideoFrame && control.Kind != providers.ScreenFrame) || control.MIME != "image/jpeg" {
			return providers.RealtimeEvent{}, api.ErrInvalid
		}
		read, stop := context.WithTimeout(ctx, 5*time.Second)
		defer stop()
		kind, payload, err := p.conn.Read(read)
		if err != nil {
			return providers.RealtimeEvent{}, err
		}
		if kind != websocket.MessageBinary {
			return providers.RealtimeEvent{}, api.ErrInvalid
		}
		return callMediaEvent(inboundCallFrame{Type: control.Kind, Data: payload, MIME: control.MIME}, p.mode)
	default:
		return parseCallFrame(data, p.mode)
	}
}

func (p *callSocketPeer) Send(ctx context.Context, event providers.RealtimeEvent) error {
	frame, err := callFrame(event, p.managed)
	if err != nil || frame.Type == "" {
		return err
	}
	if p.binaryAudio && event.Kind == providers.AudioChunk {
		frame.Binary = true
		frame.Data = nil
	}
	raw, err := json.Marshal(frame)
	if err != nil {
		return err
	}
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	write, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	if err := p.conn.Write(write, websocket.MessageText, raw); err != nil {
		return err
	}
	if frame.Binary {
		return p.conn.Write(write, websocket.MessageBinary, event.Data)
	}
	return nil
}

func callFrame(event providers.RealtimeEvent, managed bool) (outboundCallFrame, error) {
	// Internal tool arguments, tool results and provider credentials have no wire representation.
	switch event.Kind {
	case providers.AudioChunk, providers.TranscriptDelta, providers.TranscriptFinal, providers.SpeechStart, providers.SpeechEnd, providers.Interrupt, providers.CommitAudio:
	case providers.QuotaExhausted:
	case providers.AudioClear, providers.AudioDone, providers.TaskStatus:
		if !managed {
			return outboundCallFrame{}, nil
		}
	default:
		return outboundCallFrame{}, api.ErrInvalid
	}
	return outboundCallFrame{
		Type: event.Kind, Data: event.Data, MIME: event.Format.MIME, SampleRateHz: event.Format.SampleRateHz,
		Channels: event.Format.Channels, TurnID: event.TurnID, Role: event.Role, Text: event.Text,
		Sequence: event.Sequence, OffsetMS: event.Offset.Milliseconds(), TaskSessionID: event.TaskSessionID, Status: event.TaskStatus, TTFAMs: event.TTFAMilliseconds(),
	}, nil
}

func (p *callSocketPeer) Close() error {
	return p.CloseWithError(nil)
}

func (p *callSocketPeer) CloseWithError(err error) error {
	p.closeOnce.Do(func() {
		code, reason := websocket.StatusNormalClosure, "call ended"
		switch {
		case errors.Is(err, api.ErrQuotaExceeded):
			code, reason = websocket.StatusPolicyViolation, fault.Classify(err).Error()
		case errors.Is(err, api.ErrForbidden), errors.Is(err, api.ErrInvalid):
			code, reason = websocket.StatusPolicyViolation, "invalid call event"
		case err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, io.EOF):
			code, reason = websocket.StatusInternalError, "call interrupted"
		}
		p.closeErr = p.conn.Close(code, reason)
	})
	return p.closeErr
}

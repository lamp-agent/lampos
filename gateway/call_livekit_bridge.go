package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/admission"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/realtime"
)

const liveKitStartPath = "/internal/v1/realtime/calls/"

type liveKitCalls struct {
	ctx    context.Context
	cancel context.CancelFunc
	dial   realtime.LiveKitDialer
	mu     sync.Mutex
	wg     sync.WaitGroup
}

func newLiveKitCalls(ctx context.Context, dial realtime.LiveKitDialer) *liveKitCalls {
	ctx, cancel := context.WithCancel(ctx)
	return &liveKitCalls{ctx: ctx, cancel: cancel, dial: dial}
}

func (c *liveKitCalls) close() {
	c.mu.Lock()
	c.cancel()
	c.mu.Unlock()
	c.wg.Wait()
}

func (s *service) hasLiveKit() bool {
	return s.liveKitCalls != nil || (s.config.LiveKit.URL != "" && s.config.RealtimeURL != "")
}

func (s *service) startLiveKit(ctx context.Context, ticket callTicket, token string) (liveKitRoom, error) {
	if s.liveKitCalls != nil {
		return s.attachLiveKit(ctx, ticket)
	}
	target, err := callProxyTarget(s.config.RealtimeURL)
	if err != nil {
		return liveKitRoom{}, err
	}
	target.Path = strings.TrimRight(target.Path, "/") + liveKitStartPath + ticket.CallID + "/livekit"
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target.String(), nil)
	if err != nil {
		return liveKitRoom{}, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := telemetry.Transport(http.DefaultTransport).RoundTrip(req)
	if err != nil {
		return liveKitRoom{}, err
	}
	defer resp.Body.Close()
	var room liveKitRoom
	if resp.StatusCode != http.StatusCreated || decodeCallJSON(io.LimitReader(resp.Body, 8192), &room) != nil ||
		room.Room != "lamp-"+ticket.CallID || room.URL != s.config.LiveKit.URL || room.Token == "" || room.AgentIdentity == "" {
		return liveKitRoom{}, api.ErrUnavailable
	}
	return room, nil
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

func (s *service) attachLiveKit(ctx context.Context, ticket callTicket) (liveKitRoom, error) {
	c := s.liveKitCalls
	if c == nil || s.roomSigner == nil || s.kernel == nil {
		return liveKitRoom{}, api.ErrUnavailable
	}
	lease, err := s.streams.Acquire(ticket.Owner, admission.MediaStream)
	if err != nil {
		return liveKitRoom{}, err
	}
	c.mu.Lock()
	if c.ctx.Err() != nil {
		c.mu.Unlock()
		lease.Release()
		return liveKitRoom{}, c.ctx.Err()
	}
	c.wg.Add(1)
	c.mu.Unlock()
	room := realtime.Room{ID: ticket.CallID, Owner: ticket.Owner, PrimarySessionID: ticket.SessionID, Mode: ticket.callMode()}
	if err := s.callRooms.JoinLiveKit(ctx, room); err != nil {
		lease.Release()
		c.wg.Done()
		return liveKitRoom{}, err
	}
	expires := time.Unix(ticket.Expires, 0)
	grant, agentToken, user := s.roomSigner.grant(ticket.Owner, ticket.CallID, time.Now(), expires)
	go func() {
		defer c.wg.Done()
		defer lease.Release()
		defer s.leaveCallRoom(ticket)
		call, cancel := context.WithDeadline(c.ctx, ticket.activeDeadline())
		defer s.watchCallRoom(call, cancel, ticket)()
		defer s.watchCallOrg(call, cancel, ticket.Owner)()
		wire, err := c.dial(call, grant.URL, agentToken, user)
		if err != nil {
			if call.Err() == nil {
				slog.WarnContext(call, "livekit call agent could not connect")
			}
			return
		}
		defer wire.Close()
		peer := &liveKitPeer{wire: wire, controls: callSocketPeer{mode: ticket.callMode()}}
		join, stop := context.WithDeadline(call, expires)
		err = peer.awaitClient(join)
		stop()
		if err != nil {
			return
		}
		_ = s.runCall(call, ticket, peer)
	}()
	return grant, nil
}

type liveKitPeer struct {
	wire     realtime.LiveKitMediaTransport
	controls callSocketPeer
	// Send is serialized by StreamDriver. Receive may fence one in-flight
	// audio write if the user interrupts the currently playing turn.
	cut    atomic.Pointer[string]
	turn   string
	offset int64
	pcm    []byte
	next   time.Time
}

func (p *liveKitPeer) awaitClient(ctx context.Context) error {
	for {
		packet, err := p.wire.Receive(ctx)
		if err != nil {
			return err
		}
		var signal struct{ Type string }
		if packet.Data != nil && decodeCallJSON(bytes.NewReader(packet.Data), &signal) == nil && signal.Type == "client.ready" {
			return nil
		}
	}
}

func (p *liveKitPeer) Ready(ctx context.Context) error {
	return p.wire.PublishData(ctx, []byte(`{"type":"call.ready","vision":["vp8","lamp.jpeg.v1"],"resume":true}`))
}

func (p *liveKitPeer) Receive(ctx context.Context) (providers.RealtimeEvent, error) {
	for {
		packet, err := p.wire.Receive(ctx)
		if err != nil {
			return providers.RealtimeEvent{}, err
		}
		if packet.VisionUnavailable {
			if err := p.wire.PublishData(ctx, []byte(`{"type":"call.vision.fallback","topic":"lamp.jpeg.v1"}`)); err != nil {
				return providers.RealtimeEvent{}, err
			}
			continue
		}
		if packet.Data == nil {
			e := packet.Media
			if p.controls.mode == providers.Voice && (e.Kind == providers.VideoFrame || e.Kind == providers.ScreenFrame) {
				continue
			}
			return e, nil
		}
		var header struct{ Type string }
		if json.Unmarshal(packet.Data, &header) != nil {
			return providers.RealtimeEvent{}, api.ErrInvalid
		}
		switch header.Type {
		case "client.ready":
			// The bridge verifies the original SFU participant and SID before
			// accepting a retry. Never re-admit the call or reset its deadline.
			if decodeCallJSON(bytes.NewReader(packet.Data), &header) != nil {
				return providers.RealtimeEvent{}, api.ErrInvalid
			}
			if err := p.Ready(ctx); err != nil {
				return providers.RealtimeEvent{}, err
			}
			continue
		case "client.set_mode", "client.barge_in", "client.playback", string(providers.CommitAudio):
			e, err := p.controls.receiveManaged(ctx, websocket.MessageText, packet.Data)
			if err == nil && e.Kind == providers.Interrupt && e.TurnID != "" {
				id := e.TurnID
				p.cut.Store(&id)
			}
			return e, err
		default:
			return providers.RealtimeEvent{}, api.ErrForbidden
		}
	}
}

const liveKitPCMFrame = callPCMRate * 2 / 50

func (p *liveKitPeer) Send(ctx context.Context, event providers.RealtimeEvent) error {
	switch event.Kind {
	case providers.AudioChunk:
		if len(event.Data)%2 != 0 || len(event.Data) > maxTurnPCM {
			return api.ErrInvalid
		}
		if p.turn != event.TurnID {
			p.turn, p.offset, p.pcm = event.TurnID, 0, p.pcm[:0]
		}
		if cut := p.cut.Load(); cut != nil && *cut == p.turn {
			return nil
		}
		p.offset += int64(len(event.Data))
		p.pcm = append(p.pcm, event.Data...)
		event.Data = nil
		event.Offset = time.Duration(p.offset) * time.Second / (callPCMRate * 2)
		if err := p.publish(ctx, event); err != nil {
			return err
		}
		return p.writeAudio(ctx)
	case providers.AudioDone:
		if p.turn == event.TurnID {
			if len(p.pcm) > 0 {
				p.pcm = append(p.pcm, make([]byte, liveKitPCMFrame-len(p.pcm))...)
				if err := p.writeAudio(ctx); err != nil {
					return err
				}
			}
			event.Offset = time.Duration(p.offset) * time.Second / (callPCMRate * 2)
		}
	case providers.AudioClear:
		if p.turn == event.TurnID || event.TurnID == "" {
			p.pcm = p.pcm[:0]
		}
	}
	return p.publish(ctx, event)
}

func (p *liveKitPeer) writeAudio(ctx context.Context) error {
	for len(p.pcm) >= liveKitPCMFrame {
		if cut := p.cut.Load(); cut != nil && *cut == p.turn {
			p.pcm = p.pcm[:0]
			return nil
		}
		if delay := time.Until(p.next); delay > 0 {
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
		// An interrupt may have arrived during pacing.
		if cut := p.cut.Load(); cut != nil && *cut == p.turn {
			p.pcm = p.pcm[:0]
			return nil
		}
		at := time.Now()
		if err := p.wire.PublishAudio(ctx, p.pcm[:liveKitPCMFrame], at); err != nil {
			return err
		}
		p.next = at.Add(20 * time.Millisecond)
		p.pcm = p.pcm[liveKitPCMFrame:]
	}
	return nil
}

func (p *liveKitPeer) publish(ctx context.Context, event providers.RealtimeEvent) error {
	frame, err := callFrame(event, true)
	if err != nil {
		return err
	}
	raw, err := json.Marshal(frame)
	if err != nil {
		return err
	}
	return p.wire.PublishData(ctx, raw)
}

func (p *liveKitPeer) CloseWithError(err error) error {
	if errors.Is(err, api.ErrQuotaExceeded) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = p.publish(ctx, providers.RealtimeEvent{Kind: providers.QuotaExhausted, Text: "quota_exceeded"})
	}
	return p.Close()
}

func (p *liveKitPeer) Close() error { return p.wire.Close() }

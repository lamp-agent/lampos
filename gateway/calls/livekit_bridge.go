package calls

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/internalrpc"
	"github.com/lamp-agent/lampos/pkg/admission"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/realtime"
)

const LiveKitStartPath = "/internal/v1/realtime/calls/"

type Bridge struct {
	ctx    context.Context
	cancel context.CancelFunc
	dial   realtime.LiveKitDialer
	mu     sync.Mutex
	wg     sync.WaitGroup
}

func NewBridge(ctx context.Context, dial realtime.LiveKitDialer) *Bridge {
	ctx, cancel := context.WithCancel(ctx)
	return &Bridge{ctx: ctx, cancel: cancel, dial: dial}
}

func (c *Bridge) Close() {
	c.mu.Lock()
	c.cancel()
	c.mu.Unlock()
	c.wg.Wait()
}

func ProxyTarget(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("realtime_url requires an HTTP service address")
	}
	return u, nil
}

func StartRemote(ctx context.Context, origin, livekitURL, callID, token string) (LiveKitRoom, error) {
	target, err := ProxyTarget(origin)
	if err != nil {
		return LiveKitRoom{}, err
	}
	target.Path = strings.TrimRight(target.Path, "/") + LiveKitStartPath + callID + "/livekit"
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target.String(), nil)
	if err != nil {
		return LiveKitRoom{}, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := telemetry.Transport(http.DefaultTransport).RoundTrip(req)
	if err != nil {
		return LiveKitRoom{}, err
	}
	defer resp.Body.Close()
	var room LiveKitRoom
	if resp.StatusCode != http.StatusCreated || internalrpc.DecodeStrict(io.LimitReader(resp.Body, 8192), &room) != nil ||
		room.Room != "lamp-"+callID || room.URL != livekitURL || room.Token == "" || room.AgentIdentity == "" {
		return LiveKitRoom{}, api.ErrUnavailable
	}
	return room, nil
}

// Session binds a single admitted bridge connection to its verified ticket.
type Session struct {
	Ticket   Ticket
	Rooms    *realtime.Rooms
	Streams  *admission.StreamGate
	Signer   *Signer
	WatchOrg func(context.Context, context.CancelFunc, api.Scope) func()
	Run      func(context.Context, Ticket, providers.RealtimeSession) error
}

func (c *Bridge) Attach(ctx context.Context, s Session) (LiveKitRoom, error) {
	ticket := s.Ticket
	lease, err := s.Streams.Acquire(ticket.Owner, admission.MediaStream)
	if err != nil {
		return LiveKitRoom{}, err
	}
	c.mu.Lock()
	if c.ctx.Err() != nil {
		c.mu.Unlock()
		lease.Release()
		return LiveKitRoom{}, c.ctx.Err()
	}
	c.wg.Add(1)
	c.mu.Unlock()
	room := realtime.Room{ID: ticket.CallID, Owner: ticket.Owner, PrimarySessionID: ticket.SessionID, Mode: ticket.Mode()}
	if err := s.Rooms.JoinLiveKit(ctx, room); err != nil {
		lease.Release()
		c.wg.Done()
		return LiveKitRoom{}, err
	}
	expires := time.Unix(ticket.Expires, 0)
	grant, agentToken, user := s.Signer.grant(ticket.Owner, ticket.CallID, time.Now(), expires)
	go func() {
		defer c.wg.Done()
		defer lease.Release()
		defer LeaveRoom(s.Rooms, ticket)
		call, cancel := context.WithDeadline(c.ctx, ticket.ActiveDeadline())
		defer WatchRoom(call, cancel, s.Rooms, ticket)()
		defer s.WatchOrg(call, cancel, ticket.Owner)()
		wire, err := c.dial(call, grant.URL, agentToken, user)
		if err != nil {
			if call.Err() == nil {
				slog.WarnContext(call, "livekit call agent could not connect")
			}
			return
		}
		defer wire.Close()
		peer := NewLiveKitPeer(wire, ticket.Mode())
		join, stop := context.WithDeadline(call, expires)
		err = peer.awaitClient(join)
		stop()
		if err != nil {
			return
		}
		_ = s.Run(call, ticket, peer)
	}()
	return grant, nil
}

func NewLiveKitPeer(wire realtime.LiveKitMediaTransport, mode providers.CallMode) *LiveKitPeer {
	return &LiveKitPeer{wire: wire, controls: Socket{mode: mode}}
}

type LiveKitPeer struct {
	wire     realtime.LiveKitMediaTransport
	controls Socket
	receipts bool
	// StreamDriver serializes writes and cancels the currently paced
	// chunk on a verified interruption. Receive never changes playout.
	turn   string
	offset int64
	pcm    []byte
	next   time.Time
}

func (p *LiveKitPeer) awaitClient(ctx context.Context) error {
	for {
		packet, err := p.wire.Receive(ctx)
		if err != nil {
			return err
		}
		var signal struct{ Type string }
		if packet.Data != nil && internalrpc.DecodeStrict(bytes.NewReader(packet.Data), &signal) == nil && signal.Type == "client.ready" {
			return nil
		}
	}
}

// BindVision is called once before starting the stream. Feedback is
// available only when the sampler and the transport are both wired.
func (p *LiveKitPeer) BindVision(media *Media) {
	if reporter, ok := p.wire.(realtime.LiveKitVisionReporter); ok {
		media.visionReceipt = reporter.QueueVisionReceipt
		p.receipts = true
	}
}

func (p *LiveKitPeer) Ready(ctx context.Context) error {
	if p.receipts {
		return p.wire.PublishData(ctx, []byte(`{"type":"call.ready","vision":["vp8","lamp.jpeg.v1"],"resume":true,"vision_receipts":"`+realtime.LiveKitReceiptTopic+`"}`))
	}
	return p.wire.PublishData(ctx, []byte(`{"type":"call.ready","vision":["vp8","lamp.jpeg.v1"],"resume":true}`))
}

func (p *LiveKitPeer) Receive(ctx context.Context) (providers.RealtimeEvent, error) {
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
			if internalrpc.DecodeStrict(bytes.NewReader(packet.Data), &header) != nil {
				return providers.RealtimeEvent{}, api.ErrInvalid
			}
			if err := p.Ready(ctx); err != nil {
				return providers.RealtimeEvent{}, err
			}
			continue
		case "client.set_mode", "client.barge_in", "client.playback", string(providers.CommitAudio):
			return p.controls.receiveManaged(ctx, websocket.MessageText, packet.Data)
		default:
			return providers.RealtimeEvent{}, api.ErrForbidden
		}
	}
}

const LiveKitPCMFrame = callPCMRate * 2 / 50

// InterruptiblePlayback lets the driver cancel a long chunk between Opus
// packets, including while the bridge is waiting to recover signaling.
func (*LiveKitPeer) InterruptiblePlayback() bool { return true }

func (p *LiveKitPeer) Send(ctx context.Context, event providers.RealtimeEvent) error {
	switch event.Kind {
	case providers.AudioChunk:
		if len(event.Data)%2 != 0 || len(event.Data) > maxTurnPCM {
			return api.ErrInvalid
		}
		if p.turn != event.TurnID {
			p.turn, p.offset, p.pcm = event.TurnID, 0, p.pcm[:0]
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
				p.pcm = append(p.pcm, make([]byte, LiveKitPCMFrame-len(p.pcm))...)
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

func (p *LiveKitPeer) writeAudio(ctx context.Context) error {
	for len(p.pcm) >= LiveKitPCMFrame {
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
		if err := ctx.Err(); err != nil {
			return err
		}
		at := time.Now()
		if err := p.wire.PublishAudio(ctx, p.pcm[:LiveKitPCMFrame], at); err != nil {
			return err
		}
		p.next = at.Add(20 * time.Millisecond)
		p.pcm = p.pcm[LiveKitPCMFrame:]
	}
	return nil
}

func (p *LiveKitPeer) publish(ctx context.Context, event providers.RealtimeEvent) error {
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

func (p *LiveKitPeer) CloseWithError(err error) error {
	if errors.Is(err, api.ErrQuotaExceeded) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = p.publish(ctx, providers.RealtimeEvent{Kind: providers.QuotaExhausted, Text: "quota_exceeded"})
	}
	return p.Close()
}

func (p *LiveKitPeer) Close() error { return p.wire.Close() }

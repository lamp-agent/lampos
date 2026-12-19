package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"image"
	"image/jpeg"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/calls"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/realtime"
)

type testLiveKitWire struct {
	in   chan realtime.LiveKitPacket
	out  chan calls.OutboundFrame
	pcm  chan []byte
	done chan struct{}
	once sync.Once
}

func (p *testLiveKitWire) Receive(ctx context.Context) (realtime.LiveKitPacket, error) {
	select {
	case <-ctx.Done():
		return realtime.LiveKitPacket{}, ctx.Err()
	case <-p.done:
		return realtime.LiveKitPacket{}, io.EOF
	case packet := <-p.in:
		return packet, nil
	}
}

func (p *testLiveKitWire) PublishData(ctx context.Context, raw []byte) error {
	var f calls.OutboundFrame
	if err := json.Unmarshal(raw, &f); err != nil {
		return err
	}
	select {
	case p.out <- f:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *testLiveKitWire) PublishAudio(ctx context.Context, pcm []byte, _ time.Time) error {
	select {
	case p.pcm <- bytes.Clone(pcm):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *testLiveKitWire) Close() error {
	p.once.Do(func() { close(p.done) })
	return nil
}

func (p *testLiveKitWire) next(t *testing.T, ctx context.Context, kind providers.MediaKind) calls.OutboundFrame {
	t.Helper()
	for {
		select {
		case f := <-p.out:
			if f.Type == kind {
				return f
			}
		case <-ctx.Done():
			t.Fatalf("waiting for %s: %v", kind, ctx.Err())
		}
	}
}

func testRoomSigner(t *testing.T, url, key, secret string) *calls.Signer {
	t.Helper()
	cfg := LiveKitConfig{URL: url, KeyEnv: "KEY", SecretEnv: "SECRET"}
	signer, err := cfg.Signer(func(name string) string {
		if name == cfg.KeyEnv {
			return key
		}
		return secret
	})
	if err != nil {
		t.Fatal(err)
	}
	return signer
}

func newLiveKitFixture(t *testing.T, address string, signer *calls.Signer) (*service, *testLiveKitWire, *callTaskWire, api.Scope) {
	t.Helper()
	owner := api.Scope{TenantID: "private-tenant", UserID: "private-user"}
	transport := &testLiveKitWire{in: make(chan realtime.LiveKitPacket, 32), out: make(chan calls.OutboundFrame, 32), pcm: make(chan []byte, 32), done: make(chan struct{})}
	model := newCallTaskWire()
	repo := store.NewMemory()
	kernel, err := engine.NewProfileFixture(engine.Config{Store: repo, Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
		return providers.Loopback{}, nil
	}, Realtime: func(context.Context, providers.Role) (providers.RealtimeProvider, error) { return model, nil }})
	if err != nil {
		t.Fatal(err)
	}
	key := &access{keys: []credentials{{owner, sha256.Sum256([]byte("person"))}, {api.Scope{TenantID: "other", UserID: owner.UserID}, sha256.Sum256([]byte("other"))}}, signingKey: []byte(strings.Repeat("k", 32))}
	s := &service{roles: Roles{Gateway: true, Harness: true, Realtime: true}, repo: repo, kernel: kernel, access: key, roomSigner: signer}
	s.liveKitCalls = calls.NewBridge(t.Context(), func(_ context.Context, url, token, user string) (realtime.LiveKitMediaTransport, error) {
		if url != address || token == "" || len(user) != 43 {
			return nil, api.ErrInvalid
		}
		return transport, nil
	})
	t.Cleanup(s.close)
	return s, transport, model, owner
}

func TestLiveKitManagedCallUsesSharedStreamDriver(t *testing.T) {
	for _, syncContext := range []bool{true, false} {
		name, request := "synced", `{"mode":"VIDEO_CALL","transport":"auto","sync_call_context":true}`
		if !syncContext {
			name, request = "private", `{"mode":"VIDEO_CALL","transport":"livekit","sync_call_context":false}`
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			const address = "wss://sfu.example.test"
			s, wire, model, owner := newLiveKitFixture(t, address, testRoomSigner(t, address, "unit-api-key", strings.Repeat("k", 32)))
			handler := s.handler(func() bool { return true })
			const endpoint = "/v1/realtime/calls"
			res := requestAPI(t, handler, "POST", endpoint, "person", request, "", 201)
			var access callAccess
			if json.Unmarshal(res.Body.Bytes(), &access) != nil || access.LiveKit == nil || access.Transport != "livekit" || access.LiveKit.AgentIdentity == "" {
				t.Fatal("invalid LiveKit access")
			}
			_, primary, err := s.control().EnsureDot(ctx, owner)
			if err != nil {
				t.Fatal(err)
			}
			room := realtime.Room{ID: access.CallID, Owner: owner, PrimarySessionID: primary.ID, Mode: providers.Video}
			if err := s.callRooms.JoinLiveKit(ctx, room); err == nil {
				t.Fatal("second room join succeeded")
			}
			requestAPI(t, handler, "DELETE", endpoint+"/"+access.CallID, "other", "", "", 404)
			wire.in <- realtime.LiveKitPacket{Data: []byte(`{"type":"client.ready"}`)}
			wire.next(t, ctx, "call.ready")
			pcm := bytes.Repeat([]byte{30, 0}, calls.LiveKitPCMFrame/2)
			wire.in <- realtime.LiveKitPacket{Media: providers.RealtimeEvent{Kind: providers.AudioChunk, Data: pcm}}
			if e := waitCallEvent(t, ctx, model, providers.AudioChunk); !bytes.Equal(e.Data, pcm) {
				t.Fatal("input audio changed")
			}
			var jpg bytes.Buffer
			if err := jpeg.Encode(&jpg, image.NewGray(image.Rect(0, 0, 8, 8)), nil); err != nil {
				t.Fatal(err)
			}
			wire.in <- realtime.LiveKitPacket{Media: providers.RealtimeEvent{Kind: providers.ScreenFrame, Data: jpg.Bytes(), Format: providers.MediaFormat{MIME: "image/jpeg"}}}
			// The shared media buffer forwards its selected screen frame before a commit.
			wire.in <- realtime.LiveKitPacket{Data: []byte(`{"type":"audio.commit"}`)}
			waitCallEvent(t, ctx, model, providers.ScreenFrame)
			waitCallEvent(t, ctx, model, providers.CommitAudio)
			model.in <- providers.RealtimeEvent{Kind: providers.TranscriptFinal, Role: api.User, TurnID: "user", Text: "What do you see?"}
			wire.next(t, ctx, providers.TranscriptFinal)
			model.in <- providers.RealtimeEvent{Kind: providers.TranscriptDelta, Role: api.Assistant, TurnID: "agent", Text: "abcdefghij"}
			wire.next(t, ctx, providers.TranscriptDelta)
			model.in <- providers.RealtimeEvent{Kind: providers.AudioChunk, Role: api.Assistant, TurnID: "agent", Data: pcm}
			f := wire.next(t, ctx, providers.AudioChunk)
			if f.OffsetMS != 20 || len(f.Data) != 0 {
				t.Fatal("invalid audio timeline marker", f)
			}
			select {
			case raw := <-wire.pcm:
				if !bytes.Equal(raw, pcm) {
					t.Fatal("output audio changed")
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			wire.in <- realtime.LiveKitPacket{Data: []byte(`{"type":"client.barge_in","turn_id":"agent","played_audio_ms":6}`)}
			if e := waitCallEvent(t, ctx, model, providers.Interrupt); e.Offset != 6*time.Millisecond || e.Text != "abc [interrupted]" {
				t.Fatal(e)
			}
			wire.next(t, ctx, providers.AudioClear)
			if f := wire.next(t, ctx, providers.TranscriptFinal); f.Text != "abc [interrupted]" {
				t.Fatal(f)
			}
			requestAPI(t, handler, "DELETE", endpoint+"/"+access.CallID, "person", "", "", 204)
			select {
			case <-wire.done:
			case <-ctx.Done():
				t.Fatal("room remained active after owner hangup")
			}
			s.liveKitCalls.Close()
			window, err := s.repo.Recall(ctx, owner, primary.ID)
			if err != nil {
				t.Fatal(err)
			}
			var turns []string
			for _, e := range window.Events {
				if e.Call != nil {
					turns = append(turns, e.Text)
				}
			}
			if syncContext && strings.Join(turns, "|") != "What do you see?|abc [interrupted]" || !syncContext && len(turns) != 0 {
				t.Fatal(turns)
			}
		})
	}
}

func TestLiveKitResumeAndVisionFallbackRespectMode(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	wire := &testLiveKitWire{in: make(chan realtime.LiveKitPacket, 8), out: make(chan calls.OutboundFrame, 4)}
	peer := calls.NewLiveKitPeer(wire, providers.Voice)
	wire.in <- realtime.LiveKitPacket{Data: []byte(`{"type":"client.ready"}`)}
	wire.in <- realtime.LiveKitPacket{VisionUnavailable: true}
	wire.in <- realtime.LiveKitPacket{Media: providers.RealtimeEvent{Kind: providers.ScreenFrame, Data: []byte("discard")}}
	wire.in <- realtime.LiveKitPacket{Data: []byte(`{"type":"client.set_mode","mode":"VIDEO_CALL"}`)}
	wire.in <- realtime.LiveKitPacket{Media: providers.RealtimeEvent{Kind: providers.ScreenFrame, Data: []byte("sample")}}
	if e, err := peer.Receive(ctx); err != nil || e.Kind != providers.SetMode || e.Mode != providers.Video {
		t.Fatal("disabled video reached the driver", e.Kind, err)
	}
	wire.next(t, ctx, "call.ready")
	wire.next(t, ctx, "call.vision.fallback")
	if e, err := peer.Receive(ctx); err != nil || e.Kind != providers.ScreenFrame || string(e.Data) != "sample" {
		t.Fatal("missing enabled screen sample", err)
	}
	wire.in <- realtime.LiveKitPacket{Data: []byte(`{"type":"call.vision.fallback"}`)}
	if _, err := peer.Receive(ctx); err != api.ErrForbidden {
		t.Fatal("accepted forged transport event", err)
	}
}

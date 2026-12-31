package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"image/jpeg"
	"net/url"
	"os"
	"os/exec"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/calls"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/realtime"
)

// Drop decoded VP8 frames just before the sampler. The browser publishes
// real RTP to the SFU and must recover even though negotiation succeeded.
type stalledLiveKitVideo struct {
	realtime.LiveKitMediaTransport
	realtime.LiveKitVisionReporter
	dropped *atomic.Int32
}

func (s stalledLiveKitVideo) Receive(ctx context.Context) (realtime.LiveKitPacket, error) {
	for {
		p, err := s.LiveKitMediaTransport.Receive(ctx)
		if err != nil || p.Media.Kind != providers.VideoFrame || p.Media.Sequence != 0 {
			return p, err
		}
		s.dropped.Add(1)
	}
}

// TestLiveKitBrowserSFU uses a disposable LiveKit --dev instance, the real
// gateway API, browser client and StreamDriver. Only the provider is scripted.
// Run with LAMP_TEST_LIVEKIT_URL=ws://127.0.0.1:7880 and Playwright as in
// web/tests/call-browser.cjs. Never use production room credentials here.
func TestLiveKitBrowserSFU(t *testing.T) {
	address := os.Getenv("LAMP_TEST_LIVEKIT_URL")
	if address == "" {
		t.Skip("set LAMP_TEST_LIVEKIT_URL to an isolated loopback LiveKit --dev server")
	}
	u, err := url.Parse(address)
	if err != nil || u.Scheme != "ws" || u.Hostname() != "127.0.0.1" || u.User != nil ||
		u.Port() == "" || u.RawQuery != "" || u.Fragment != "" || u.Path != "" {
		t.Fatal("expected ws://127.0.0.1:<port>")
	}
	for _, codec := range []string{"vp8", "jpeg", "stalled"} {
		t.Run(codec, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 32*time.Second)
			defer cancel()
			s, _, model, _ := newLiveKitFixture(t, address, testRoomSigner(t, address, "devkey", "secret"))
			s.liveKitCalls.Close()
			var dropped atomic.Int32
			s.liveKitCalls = calls.NewBridge(t.Context(), func(ctx context.Context, url, token, identity string) (realtime.LiveKitMediaTransport, error) {
				wire, err := realtime.DialLiveKit(ctx, url, token, identity)
				if err != nil || codec != "stalled" {
					return wire, err
				}
				return stalledLiveKitVideo{wire, wire.(realtime.LiveKitVisionReporter), &dropped}, nil
			})
			handler := s.handler(func() bool { return true })
			const path = "/v1/realtime/calls"
			res := requestAPI(t, handler, "POST", path, "person", `{"mode":"VIDEO_CALL","transport":"livekit","sync_call_context":false}`, "", 201)
			var access callAccess
			if json.Unmarshal(res.Body.Bytes(), &access) != nil || access.LiveKit == nil {
				t.Fatal("no room grant")
			}
			defer requestAPI(t, handler, "DELETE", path+"/"+access.CallID, "person", "", "", 204)

			// Pass the short-lived grant through stdin only, never argv or logs.
			raw, err := json.Marshal(access.LiveKit)
			if err != nil {
				t.Fatal(err)
			}
			cmd := exec.CommandContext(ctx, "node", "../web/tests/livekit-sfu.cjs", codec)
			cmd.Stdin = bytes.NewReader(raw)
			var stages bytes.Buffer
			cmd.Stdout = &stages
			done := make(chan error, 1)
			go func() { done <- cmd.Run() }()
			var audio, frame, responded bool
			for {
				select {
				case err := <-done:
					if err != nil || !responded {
						t.Fatalf("browser %v, stages %q, audio=%v frame=%v", err, stages.String(), audio, frame)
					}
					if codec == "stalled" && dropped.Load() == 0 {
						t.Fatal("no negotiated VP8 frame was dropped")
					}
					t.Log(stages.String())
					return
				case e := <-model.out:
					switch e.Kind {
					case providers.AudioChunk:
						audio = audio || (len(e.Data) > 0 && e.Format.SampleRateHz == 24000)
					case providers.ScreenFrame, providers.VideoFrame:
						cfg, err := jpeg.DecodeConfig(bytes.NewReader(e.Data))
						if err != nil || e.Sequence != 0 || cfg.Width > 768 || cfg.Height > 768 || (e.Kind == providers.ScreenFrame) != (codec == "jpeg") {
							t.Fatal("unexpected model image")
						}
						frame = true
					}
					if audio && frame && !responded {
						responded = true
						model.in <- providers.RealtimeEvent{Kind: providers.TranscriptFinal, Role: api.User, TurnID: "utterance", Text: "A synthetic test utterance."}
						model.in <- providers.RealtimeEvent{Kind: providers.AudioChunk, Role: api.Assistant, TurnID: "reply", Data: bytes.Repeat([]byte{64, 12}, calls.LiveKitPCMFrame*10)}
					}
				}
			}
		})
	}
}

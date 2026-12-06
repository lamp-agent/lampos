package gateway

import (
	"bytes"
	"context"
	"image"
	"image/color"
	"image/draw"
	"image/jpeg"
	"strings"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/providers"
)

// The synthetic visual observer names only colors decoded from frames actually
// received at the provider boundary. Frame timestamps come from the ingress.
type evalFrameObserver struct {
	mu     sync.Mutex
	frames []string
}
type evalFrameSession struct {
	providers.RealtimeSession
	observer *evalFrameObserver
}

func (o *evalFrameObserver) Open(ctx context.Context, opts providers.RealtimeOptions) (providers.RealtimeSession, error) {
	fixture := contextEvalCall{spoken: "Describe the observed color sequence."}
	session, err := fixture.Open(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &evalFrameSession{session, o}, nil
}
func (s *evalFrameSession) Send(ctx context.Context, e providers.RealtimeEvent) error {
	if e.Kind == providers.VideoFrame {
		img, err := jpeg.Decode(bytes.NewReader(e.Data))
		if err != nil {
			return err
		}
		r, g, b, _ := img.At(3, 3).RGBA()
		name := "unknown"
		switch {
		case r > 2*g && r > 2*b:
			name = "red"
		case g > 2*r && g > 2*b:
			name = "green"
		case b > 2*r && b > 2*g:
			name = "blue"
		}
		s.observer.mu.Lock()
		s.observer.frames = append(s.observer.frames, name)
		s.observer.mu.Unlock()
	}
	return s.RealtimeSession.Send(ctx, e)
}
func (s *evalFrameSession) Receive(ctx context.Context) (providers.RealtimeEvent, error) {
	e, err := s.RealtimeSession.Receive(ctx)
	if err == nil && e.Role == api.Assistant && (e.Kind == providers.TranscriptFinal || e.Kind == providers.TranscriptDelta) {
		s.observer.mu.Lock()
		e.Text = handoffPrefix + strings.Join(s.observer.frames, ",")
		s.observer.mu.Unlock()
	}
	return e, err
}

func (e *nativeEpisode) runVision(ctx context.Context, in nativeInput) error {
	observer := new(evalFrameObserver)
	if err := e.open(ctx, contextEvalChat{scenario: "vision_keyframe", question: in.Prompt}, func(c *engine.Config) {
		c.Realtime = func(context.Context, providers.Role) (providers.RealtimeProvider, error) { return observer, nil }
	}); err != nil {
		return err
	}
	if err := e.turn(ctx, "Start a video observation."); err != nil {
		return err
	}
	id := newUUID()
	ingress := newCallMedia(e.owner, e.session.ID, id, providers.Video, false, nil)
	base := time.Unix(1000, 0)
	device := &contextEvalDevice{in: make(chan providers.RealtimeEvent, 5), done: make(chan struct{}), start: time.Now()}
	frames := []struct {
		dt time.Duration
		c  color.RGBA
	}{{0, color.RGBA{R: 255, A: 255}}, {250 * time.Millisecond, color.RGBA{G: 255, A: 255}}, {time.Second, color.RGBA{B: 255, A: 255}}, {2 * time.Second, color.RGBA{B: 255, A: 255}}}
	accepted := []int64{}
	for _, f := range frames {
		ingress.now = func() time.Time { return base.Add(f.dt) }
		img := image.NewRGBA(image.Rect(0, 0, 32, 32))
		draw.Draw(img, img.Bounds(), image.NewUniform(f.c), image.Point{}, draw.Src)
		var buf bytes.Buffer
		if err := jpeg.Encode(&buf, img, nil); err != nil {
			return err
		}
		received, ok, err := ingress.Input(ctx, providers.RealtimeEvent{Kind: providers.VideoFrame, Format: providers.MediaFormat{MIME: "image/jpeg"}, Data: buf.Bytes()})
		if err != nil {
			return err
		}
		if ok {
			device.in <- received
			accepted = append(accepted, f.dt.Milliseconds())
		}
	}
	device.in <- providers.RealtimeEvent{Kind: providers.CommitAudio}
	syncCall := true
	if e.req.Variant.SyncCallContext != nil {
		syncCall = *e.req.Variant.SyncCallContext
	}
	req := engine.CallRequest{Owner: e.owner, SessionID: e.session.ID, CallID: id, Mode: providers.Video, SyncCallContext: syncCall, Overrides: e.overrides, Options: providers.RealtimeOptions{PlaybackACK: true}}
	if err := (engine.StreamDriver{Harness: e.h}).Run(ctx, req, device); err != nil {
		return err
	}
	e.metrics.TTFAMS = device.firstAudioMS
	if err := e.turn(ctx, in.Prompt); err != nil {
		return err
	}
	observer.mu.Lock()
	defer observer.mu.Unlock()
	e.output = map[string]any{"answer": e.answer, "received_colors": observer.frames, "accepted_frame_ms": accepted, "submitted_frames": len(frames)}
	e.observe("vision.sampled", e.output)
	return nil
}

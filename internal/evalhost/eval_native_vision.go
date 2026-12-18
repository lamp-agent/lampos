package evalhost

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
	"github.com/lamp-agent/lampos/gateway"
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
		e.Text = gateway.EvalHandoffPrefix + strings.Join(s.observer.frames, ",")
		s.observer.mu.Unlock()
	}
	return e, err
}

func (e *nativeEpisode) runVision(ctx context.Context, in nativeInput) error {
	observer := new(evalFrameObserver)
	if err := e.Open(ctx, gateway.ContextEvalChat("vision_keyframe", in.Prompt), func(c *engine.Config) {
		c.Realtime = func(context.Context, providers.Role) (providers.RealtimeProvider, error) { return observer, nil }
	}); err != nil {
		return err
	}
	if err := e.Turn(ctx, "Start a video observation."); err != nil {
		return err
	}
	id := newUUID()
	var now time.Time
	ingress := e.VideoIngress(id, func() time.Time { return now })
	base := time.Unix(1000, 0)
	device := &contextEvalDevice{in: make(chan providers.RealtimeEvent, 5), done: make(chan struct{}), start: time.Now()}
	frames := []struct {
		dt time.Duration
		c  color.RGBA
	}{{0, color.RGBA{R: 255, A: 255}}, {250 * time.Millisecond, color.RGBA{G: 255, A: 255}}, {time.Second, color.RGBA{B: 255, A: 255}}, {2 * time.Second, color.RGBA{B: 255, A: 255}}}
	accepted := []int64{}
	for _, f := range frames {
		now = base.Add(f.dt)
		img := image.NewRGBA(image.Rect(0, 0, 32, 32))
		draw.Draw(img, img.Bounds(), image.NewUniform(f.c), image.Point{}, draw.Src)
		var buf bytes.Buffer
		if err := jpeg.Encode(&buf, img, nil); err != nil {
			return err
		}
		received, ok, err := ingress(ctx, providers.RealtimeEvent{Kind: providers.VideoFrame, Format: providers.MediaFormat{MIME: "image/jpeg"}, Data: buf.Bytes()})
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
	if e.Request.Variant.SyncCallContext != nil {
		syncCall = *e.Request.Variant.SyncCallContext
	}
	req := engine.CallRequest{Owner: e.Owner, SessionID: e.Session.ID, CallID: id, Mode: providers.Video, SyncCallContext: syncCall, Overrides: e.Overrides, Options: providers.RealtimeOptions{PlaybackACK: true}}
	if err := (engine.StreamDriver{Harness: e.Harness}).Run(ctx, req, device); err != nil {
		return err
	}
	e.Metrics.TTFAMS = device.firstAudioMS
	if err := e.Turn(ctx, in.Prompt); err != nil {
		return err
	}
	observer.mu.Lock()
	defer observer.mu.Unlock()
	e.Output = map[string]any{"answer": e.Answer, "received_colors": observer.frames, "accepted_frame_ms": accepted, "submitted_frames": len(frames)}
	e.Observe("vision.sampled", e.Output)
	return nil
}

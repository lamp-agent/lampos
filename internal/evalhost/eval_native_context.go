package evalhost

import (
	"bytes"
	"context"
	"fmt"
	"image"
	"image/jpeg"
	"io"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/providers"
)

type contextEvalCall struct {
	spoken        string
	barge         bool
	seedReference string
	mode          providers.CallMode
}

func (f *contextEvalCall) Open(ctx context.Context, opts providers.RealtimeOptions) (providers.RealtimeSession, error) {
	f.seedReference = gateway.EvalReference(opts.Context)
	f.mode = opts.Mode
	answer := gateway.EvalHandoffPrefix + f.seedReference + " | " + f.spoken
	if f.barge {
		answer = f.spoken
	}
	const item = "eval-answer"
	events := []providers.RealtimeEvent{
		{Kind: providers.TranscriptFinal, Role: api.User, TurnID: "eval-question", Text: f.spoken},
		{Kind: providers.TranscriptDelta, Role: api.Assistant, TurnID: item, Text: answer},
		{Kind: providers.AudioChunk, Role: api.Assistant, TurnID: item, Data: make([]byte, 48000), Format: providers.MediaFormat{MIME: "audio/pcm", SampleRateHz: 24000, Channels: 1}},
		{Kind: providers.AudioDone, Role: api.Assistant, TurnID: item},
		{Kind: providers.TranscriptFinal, Role: api.Assistant, TurnID: item, Text: answer},
	}
	var steps []providers.RealtimeScriptStep
	if opts.Mode == providers.Video {
		steps = append(steps, providers.RealtimeScriptStep{On: providers.VideoFrame})
	}
	steps = append(steps, providers.RealtimeScriptStep{On: providers.CommitAudio, Emit: events})
	return providers.NewScriptedLoopback(steps...).Open(ctx, opts)
}

// The synthetic device acknowledges one second of real PCM, or cuts playback
// at 300 ms. It waits for the coordinator's final before hanging up.
type contextEvalDevice struct {
	in             chan providers.RealtimeEvent
	done           chan struct{}
	barge, cleared bool
	start          time.Time
	firstAudioMS   *float64
}

func newContextEvalDevice(barge bool, mode providers.CallMode) (*contextEvalDevice, error) {
	p := &contextEvalDevice{in: make(chan providers.RealtimeEvent, 2), done: make(chan struct{}), barge: barge, start: time.Now()}
	if mode == providers.Video {
		var frame bytes.Buffer
		if err := jpeg.Encode(&frame, image.NewGray(image.Rect(0, 0, 16, 16)), nil); err != nil {
			return nil, err
		}
		p.in <- providers.RealtimeEvent{Kind: providers.VideoFrame, Format: providers.MediaFormat{MIME: "image/jpeg"}, Data: frame.Bytes()}
	}
	p.in <- providers.RealtimeEvent{Kind: providers.CommitAudio}
	return p, nil
}
func (p *contextEvalDevice) Close() error { return nil }
func (p *contextEvalDevice) Receive(ctx context.Context) (providers.RealtimeEvent, error) {
	select {
	case <-ctx.Done():
		return providers.RealtimeEvent{}, ctx.Err()
	case <-p.done:
		return providers.RealtimeEvent{}, io.EOF
	case e := <-p.in:
		return e, nil
	}
}
func (p *contextEvalDevice) Send(ctx context.Context, e providers.RealtimeEvent) error {
	switch e.Kind {
	case providers.AudioChunk:
		if len(e.Data) > 0 && p.firstAudioMS == nil {
			elapsed := float64(time.Since(p.start)) / float64(time.Millisecond)
			p.firstAudioMS = &elapsed
		}
	case providers.AudioDone:
		ack := providers.RealtimeEvent{TurnID: e.TurnID, Kind: providers.PlaybackAck, Offset: time.Second}
		if p.barge {
			ack.Kind, ack.Offset = providers.Interrupt, 300*time.Millisecond
		}
		select {
		case p.in <- ack:
		case <-ctx.Done():
			return ctx.Err()
		}
	case providers.AudioClear:
		p.cleared = true
	case providers.TranscriptFinal:
		if e.Role == api.Assistant {
			select {
			case <-p.done:
			default:
				close(p.done)
			}
		}
	}
	return ctx.Err()
}

func (e *nativeEpisode) runContext(ctx context.Context, scenario string, in nativeInput) error {
	if strings.TrimSpace(in.Fact) == "" || strings.TrimSpace(in.Prompt) == "" {
		return fmt.Errorf("%w: context episode requires a fact and a follow-up prompt", api.ErrInvalid)
	}
	model := gateway.ContextEvalChat(scenario, in.Prompt)
	if strings.TrimSpace(in.Spoken) == "" {
		return fmt.Errorf("%w: call episode requires spoken input", api.ErrInvalid)
	}
	fixture := &contextEvalCall{spoken: in.Spoken, barge: scenario == "call_barge"}
	if err := e.Open(ctx, model, func(c *engine.Config) {
		c.Realtime = func(context.Context, providers.Role) (providers.RealtimeProvider, error) { return fixture, nil }
	}); err != nil {
		return err
	}
	if err := e.Turn(ctx, gateway.EvalReferencePrefix+in.Fact); err != nil {
		return err
	}
	mode := providers.Voice
	if scenario == "video_recall" {
		mode = providers.Video
	}
	syncCall := scenario != "private_call"
	if e.Request.Variant.SyncCallContext != nil {
		syncCall = *e.Request.Variant.SyncCallContext
	}
	device, err := newContextEvalDevice(fixture.barge, mode)
	if err != nil {
		return err
	}
	callID := newUUID()
	req := engine.CallRequest{Owner: e.Owner, SessionID: e.Session.ID, CallID: callID, Mode: mode, Overrides: e.Overrides, SyncCallContext: syncCall, Options: providers.RealtimeOptions{PlaybackACK: true}}
	if err := (engine.StreamDriver{Harness: e.Harness}).Run(ctx, req, device); err != nil {
		return err
	}
	e.Metrics.TTFAMS = device.firstAudioMS
	events, err := e.Store.History(ctx, e.Owner, e.Session.ID, 0, 64)
	if err != nil {
		return err
	}
	var count int
	var modalities []api.Modality
	for _, event := range events {
		if event.Call != nil && event.Call.CallID == callID {
			count++
			modalities = append(modalities, event.Modality)
		}
	}
	if err := e.Turn(ctx, in.Prompt); err != nil {
		return err
	}
	e.Output = map[string]any{"answer": e.Answer, "call_seeded": fixture.seedReference == in.Fact, "call_turns": count, "mode": fixture.mode, "cleared": device.cleared}
	e.Observe("context.call", map[string]any{"transport": "scripted_loopback", "canonical_modalities": modalities, "playback_cleared": device.cleared, "sync_call_context": syncCall})
	return nil
}

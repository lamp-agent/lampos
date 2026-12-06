package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"image"
	"image/jpeg"
	"io"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

const referencePrefix = "Reference: "
const handoffPrefix = "Call handoff: "

// This extractive fixture can only answer from messages that reached the model.
// No grading oracle, seed value or canonical storage handle is available to it.
type contextEvalChat struct{ scenario, question string }

func markedText(messages []providers.Message, prefix string) string {
	for i := len(messages) - 1; i >= 0; i-- {
		for _, part := range messages[i].Parts {
			if value, ok := strings.CutPrefix(part.Text, prefix); ok {
				return value
			}
		}
	}
	return ""
}

func (m contextEvalChat) Complete(ctx context.Context, r providers.ChatRequest) (providers.ChatResult, error) {
	if err := ctx.Err(); err != nil {
		return providers.ChatResult{}, err
	}
	if len(r.Messages) == 0 || len(r.Messages[len(r.Messages)-1].Parts) == 0 {
		return providers.ChatResult{}, api.ErrInvalid
	}
	last := r.Messages[len(r.Messages)-1].Parts[0].Text
	answer := "Recorded."
	if len(r.Messages[0].Parts) > 0 && strings.HasPrefix(r.Messages[0].Parts[0].Text, "Summarize the supplied historical conversation") {
		var doc struct {
			Previous string `json:"previous_summary"`
			Prefix   []struct {
				Role api.Role
				Text string
			} `json:"evicted_events"`
		}
		if err := json.Unmarshal([]byte(last), &doc); err != nil {
			return providers.ChatResult{}, err
		}
		answer = doc.Previous
		for _, rec := range doc.Prefix {
			if rec.Role == api.User && strings.HasPrefix(rec.Text, referencePrefix) {
				answer = rec.Text
			}
		}
		if answer == "" {
			answer = "Earlier entries were recorded."
		}
	} else if last == m.question {
		prior := r.Messages[:len(r.Messages)-1]
		switch m.scenario {
		case "compact_recall", "cold_recall":
			answer = markedText(prior, referencePrefix)
		case "call_barge":
			answer = ""
			for _, msg := range prior {
				if msg.Role == api.Assistant {
					for _, part := range msg.Parts {
						if strings.HasSuffix(part.Text, "[interrupted]") {
							answer = part.Text
						}
					}
				}
			}
		default:
			answer = markedText(prior, handoffPrefix)
		}
		if answer == "" {
			answer = "unavailable"
		}
	}
	return providers.ChatResult{Message: providers.Message{Role: api.Assistant, Parts: []providers.Part{{Text: answer}}}, FinishReason: "stop"}, nil
}

func (m contextEvalChat) Stream(ctx context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	reply, err := m.Complete(ctx, r)
	if err != nil {
		return err
	}
	return emit(providers.ChatDelta{Text: reply.Message.Parts[0].Text, FinishReason: reply.FinishReason})
}

type contextEvalCall struct {
	spoken        string
	barge         bool
	seedReference string
	mode          providers.CallMode
}

func (f *contextEvalCall) Open(ctx context.Context, opts providers.RealtimeOptions) (providers.RealtimeSession, error) {
	f.seedReference = markedText(opts.Context, referencePrefix)
	f.mode = opts.Mode
	answer := handoffPrefix + f.seedReference + " | " + f.spoken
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
	model := contextEvalChat{scenario: scenario, question: in.Prompt}
	if scenario == "compact_recall" || scenario == "cold_recall" {
		return e.runColdContext(ctx, model, in)
	}
	if strings.TrimSpace(in.Spoken) == "" {
		return fmt.Errorf("%w: call episode requires spoken input", api.ErrInvalid)
	}
	fixture := &contextEvalCall{spoken: in.Spoken, barge: scenario == "call_barge"}
	if err := e.open(ctx, model, func(c *engine.Config) {
		c.Realtime = func(context.Context, providers.Role) (providers.RealtimeProvider, error) { return fixture, nil }
	}); err != nil {
		return err
	}
	if err := e.turn(ctx, referencePrefix+in.Fact); err != nil {
		return err
	}
	mode := providers.Voice
	if scenario == "video_recall" {
		mode = providers.Video
	}
	syncCall := scenario != "private_call"
	if e.req.Variant.SyncCallContext != nil {
		syncCall = *e.req.Variant.SyncCallContext
	}
	device, err := newContextEvalDevice(fixture.barge, mode)
	if err != nil {
		return err
	}
	callID := newUUID()
	req := engine.CallRequest{Owner: e.owner, SessionID: e.session.ID, CallID: callID, Mode: mode, Overrides: e.overrides, SyncCallContext: syncCall, Options: providers.RealtimeOptions{PlaybackACK: true}}
	if err := (engine.StreamDriver{Harness: e.h}).Run(ctx, req, device); err != nil {
		return err
	}
	e.metrics.TTFAMS = device.firstAudioMS
	events, err := e.store.History(ctx, e.owner, e.session.ID, 0, 64)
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
	if err := e.turn(ctx, in.Prompt); err != nil {
		return err
	}
	e.output = map[string]any{"answer": e.answer, "call_seeded": fixture.seedReference == in.Fact, "call_turns": count, "mode": fixture.mode, "cleared": device.cleared}
	e.observe("context.call", map[string]any{"transport": "scripted_loopback", "canonical_modalities": modalities, "playback_cleared": device.cleared, "sync_call_context": syncCall})
	return nil
}

func (e *nativeEpisode) runColdContext(ctx context.Context, model contextEvalChat, in nativeInput) error {
	rounds := in.Rounds
	if rounds < 11 || rounds > 64 {
		return fmt.Errorf("%w: compaction episode requires 11 to 64 turns", api.ErrInvalid)
	}
	window, err := newEvalWindow(e.repo, e.opts.Redis)
	if err != nil {
		return err
	}
	e.store = window.cached
	if err := e.open(ctx, model, func(c *engine.Config) {
		configureEvalCompaction(c, window.cached)
	}); err != nil {
		return err
	}
	if err := e.turn(ctx, referencePrefix+in.Fact); err != nil {
		return err
	}
	for i := 1; i < rounds; i++ {
		if err := e.turn(ctx, fmt.Sprintf("Log entry %d is complete.", i)); err != nil {
			return err
		}
	}
	warm, err := window.cached.Recall(ctx, e.owner, e.session.ID)
	if err != nil {
		return err
	}
	if err := window.expire(ctx); err != nil {
		return err
	}
	readers := 1
	if model.scenario == "cold_recall" {
		readers = 8
	}
	w, reads, refilled, err := window.probe(ctx, e.owner, e.session.ID, readers)
	if err != nil {
		return err
	}
	sourceEvicted := true
	for _, event := range w.Events {
		if event.Role == api.User && event.Text == referencePrefix+in.Fact {
			sourceEvicted = false
		}
	}
	summary := w.Summary != nil && w.Summary.CoveredThrough > 0 && w.Head == warm.Head
	if err := e.turn(ctx, in.Prompt); err != nil {
		return err
	}
	e.output = map[string]any{"answer": e.answer, "summary_present": summary, "source_evicted": sourceEvicted, "cold_reads": reads, "cache_refilled": refilled}
	var covered uint64
	if w.Summary != nil {
		covered = w.Summary.CoveredThrough
	}
	e.observe("context.cold_recall", map[string]any{"store": e.opts.Storage, "cache": window.name, "readers": readers, "cold_reads": reads, "summary_covered_through": covered, "warm_head": warm.Head, "restored_head": w.Head, "cache_refilled": refilled})
	return nil
}

func configureEvalCompaction(c *engine.Config, repo store.Repository) {
	chat := c.Chat
	c.Compact = func(ctx context.Context, session harness.Session, p engine.HarnessProfile) error {
		summary, err := chat(ctx, providers.Compactor)
		if err != nil {
			return err
		}
		return store.Compact(ctx, repo, session, p.WindowPolicy(), summary)
	}
}

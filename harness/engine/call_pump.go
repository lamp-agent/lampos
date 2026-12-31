package engine

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/providers"
)

type callWork struct {
	event  providers.RealtimeEvent
	played *time.Duration
	stop   <-chan providers.RealtimeEvent
}

type pendingCallStop struct {
	turn  *spokenTurn
	ready chan providers.RealtimeEvent
	until time.Time
}

type callPacket struct {
	e   providers.RealtimeEvent
	err error
}

func readCall(ctx context.Context, session providers.RealtimeSession, out chan<- callPacket) {
	for {
		e, err := session.Receive(ctx)
		select {
		case out <- callPacket{e, err}:
		case <-ctx.Done():
			return
		}
		if err != nil {
			return
		}
	}
}

type callRoom struct {
	mode                       providers.CallMode
	media                      CallMedia
	input, up, down            *callWriter
	playback                   *callPlayback
	work                       chan callWork
	userModes                  map[string]providers.CallMode
	userFinals                 map[string][32]byte
	stops                      map[string]pendingCallStop
	userSpeaking, waitingReply bool
	latestUser                 string
	lastSpeech                 time.Time
	callbacks                  []string
	announcing                 bool
}

func (r *callRoom) record(e providers.RealtimeEvent, played *time.Duration) error {
	select {
	case r.work <- callWork{event: e, played: played}:
		return nil
	default:
		return fmt.Errorf("%w: call history worker backlog", api.ErrInvalid)
	}
}

func (r *callRoom) final(e providers.RealtimeEvent, played *time.Duration) error {
	if err := r.record(e, played); err != nil {
		return err
	}
	return r.down.push(e)
}

func (r *callRoom) interrupt(e providers.RealtimeEvent, notifyProvider bool) error {
	t := r.playback.turns[e.TurnID]
	if e.TurnID == "" {
		t = r.playback.first()
	}
	final, played := r.playback.cut(e.TurnID, e.Offset)
	if final == nil {
		return nil
	}
	clearEvent := providers.RealtimeEvent{Kind: providers.AudioClear, TurnID: final.TurnID, ResponseID: final.ResponseID, ContentIndex: final.ContentIndex, Offset: played}
	if err := r.down.push(clearEvent); err != nil {
		return err
	}
	awaitStop := r.playback.ack && e.Offset < 0
	if notifyProvider {
		interrupt := clearEvent
		interrupt.Kind, interrupt.Text = providers.Interrupt, final.Text
		interrupt.CancelOnly = awaitStop
		if err := r.up.push(interrupt); err != nil {
			return err
		}
	}
	r.waitingReply = false
	if awaitStop {
		stop := pendingCallStop{turn: t, ready: make(chan providers.RealtimeEvent, 1), until: time.Now().Add(250 * time.Millisecond)}
		select {
		case r.work <- callWork{stop: stop.ready}:
			r.stops[final.TurnID] = stop
			return nil
		default:
			return fmt.Errorf("%w: call history worker backlog", api.ErrInvalid)
		}
	}
	return r.final(*final, &played)
}

func (r *callRoom) finishStop(id string, offset time.Duration, connected bool) error {
	stop, ok := r.stops[id]
	if !ok {
		return nil
	}
	delete(r.stops, id)
	e, _ := stop.turn.prefix(offset)
	stop.ready <- *e
	if !connected {
		return nil
	}
	adjust := *e
	adjust.Kind = providers.Interrupt
	if err := r.up.push(adjust); err != nil {
		return err
	}
	return r.down.push(*e)
}

// More than one generated item can be buffered at the browser. When the user
// starts speaking, clear all earlier output, including an entirely unheard item.
func (r *callRoom) barge(e providers.RealtimeEvent) error {
	if e.TurnID != "" && r.playback.turns[e.TurnID] == nil {
		return nil
	}
	if err := r.interrupt(e, true); err != nil {
		return err
	}
	for r.playback.first() != nil {
		if err := r.interrupt(providers.RealtimeEvent{Offset: -1}, true); err != nil {
			return err
		}
	}
	return nil
}

func (r *callRoom) client(e providers.RealtimeEvent) error {
	switch e.Kind {
	case providers.Interrupt:
		if e.Offset < 0 {
			return api.ErrInvalid
		}
		if _, pending := r.stops[e.TurnID]; pending {
			return r.finishStop(e.TurnID, e.Offset, true)
		}
		if e.TurnID == "" && r.playback.first() == nil && !r.playback.ack {
			return r.up.push(e) // old clients could cancel a generation before its first frame
		}
		return r.barge(e)
	case providers.PlaybackAck:
		if e.TurnID == "" || e.Offset < 0 {
			return api.ErrInvalid
		}
		if stop, ok := r.stops[e.TurnID]; ok {
			stop.turn.played = max(stop.turn.played, min(e.Offset, stop.turn.generated))
			return nil
		}
		if final := r.playback.played(e); final != nil {
			return r.final(*final, nil)
		}
		return nil
	case providers.SetMode:
		if e.Mode != providers.Voice && e.Mode != providers.Video {
			return api.ErrInvalid
		}
		r.mode = e.Mode
		return r.input.push(e)
	case providers.VideoFrame, providers.ScreenFrame:
		if r.mode != providers.Video {
			return api.ErrInvalid
		}
	case providers.AudioChunk, providers.CommitAudio:
	default:
		return fmt.Errorf("%w: unexpected client media event", api.ErrInvalid)
	}
	return r.input.push(e)
}

func (r *callRoom) writeUp(ctx context.Context, e providers.RealtimeEvent, send func(providers.RealtimeEvent) error) error {
	if r.media != nil {
		switch e.Kind {
		case providers.SetMode:
			if err := r.media.SetMode(e.Mode); err != nil {
				return err
			}
		case providers.AudioChunk, providers.VideoFrame, providers.ScreenFrame, providers.CommitAudio:
			next, keep, err := r.media.Input(ctx, e)
			if err != nil || !keep {
				return err
			}
			e = next
		}
	}
	return send(e)
}

func (r *callRoom) provider(e providers.RealtimeEvent) error {
	e.Mode = r.mode
	if e.Kind == providers.TranscriptFinal && e.Role == api.User {
		if len(e.Text) > 256<<10 || e.TurnID == "" {
			return api.ErrInvalid
		}
		if prior, done := r.userFinals[e.TurnID]; done {
			if prior != sha256.Sum256([]byte(e.Text)) {
				return api.ErrConflict
			}
			return nil
		}
	}
	if e.Kind == providers.TranscriptFinal && e.Role == api.User && strings.TrimSpace(e.Text) == "" {
		e.Kind = providers.UserTurnDiscarded
	}
	if (e.Kind == providers.UserTurnDiscarded || e.Kind == providers.SpeechStart || e.Kind == providers.SpeechEnd) && e.TurnID == "" {
		return fmt.Errorf("%w: missing speech item ID", api.ErrInvalid)
	}
	// A replayed VAD event cannot reopen media that has already been committed.
	if _, done := r.userFinals[e.TurnID]; done && (e.Kind == providers.SpeechStart || e.Kind == providers.SpeechEnd || e.Kind == providers.UserTurnDiscarded) {
		return nil
	}
	if e.TurnID != "" && (e.Kind == providers.AudioChunk || e.Kind == providers.AudioDone) {
		e.Role = api.Assistant
	}
	if _, closed := r.playback.closed[e.TurnID]; e.Role == api.Assistant && closed &&
		(e.Kind == providers.AudioChunk || e.Kind == providers.AudioDone || e.Kind == providers.TranscriptFinal || e.Kind == providers.TranscriptDelta) {
		_, _, err := r.playback.observe(e)
		return err
	}
	if e.Kind == providers.SpeechStart {
		if err := r.barge(providers.RealtimeEvent{Offset: -1}); err != nil {
			return err
		}
	}
	if r.media != nil {
		if err := r.media.Observe(e); err != nil {
			return err
		}
	}
	r.lastSpeech = time.Now()
	switch e.Kind {
	case providers.SpeechStart:
		r.userSpeaking = true
		r.latestUser = e.TurnID
		if len(r.userModes) >= 4096 {
			return api.ErrInvalid
		}
		r.userModes[e.TurnID] = r.mode
		if err := r.record(e, nil); err != nil {
			return err
		}
	case providers.SpeechEnd:
		if r.latestUser == "" || r.latestUser == e.TurnID {
			r.latestUser = e.TurnID
			r.userSpeaking = false
			r.waitingReply = true
		}
	case providers.UserTurnDiscarded:
		delete(r.userModes, e.TurnID)
		if r.latestUser == e.TurnID {
			r.userSpeaking, r.waitingReply = false, false
		}
		return nil
	case providers.Interrupt:
		if current := r.playback.first(); current != nil && (e.TurnID == current.item.TurnID || e.TurnID == current.item.ResponseID || e.ResponseID != "" && e.ResponseID == current.item.ResponseID) {
			return r.interrupt(providers.RealtimeEvent{TurnID: current.item.TurnID, Offset: -1}, false)
		}
		// A late response.cancel acknowledgement is not a second device clear.
		return nil
	case providers.AudioClear:
		// A provider with server-side barge-in has already stopped this item.
		// Use the device's playback cursor to commit only the audible prefix.
		if r.playback.turns[e.TurnID] != nil {
			return r.interrupt(providers.RealtimeEvent{TurnID: e.TurnID, Offset: -1}, false)
		}
		if _, closed := r.playback.closed[e.TurnID]; closed {
			return nil
		}
	case providers.ToolCallReady, providers.ToolBatchReady:
		return r.record(e, nil)
	case providers.AudioChunk, providers.AudioDone, providers.TranscriptDelta, providers.TranscriptFinal:
		if e.Role == api.Assistant {
			r.announcing = false
			r.waitingReply = false
			forward, final, err := r.playback.observe(e)
			if err != nil {
				return err
			}
			if forward {
				if err := r.down.push(e); err != nil {
					return err
				}
			}
			if final != nil {
				return r.final(*final, nil)
			}
			return nil
		}
		if e.Kind == providers.TranscriptFinal && e.Role == api.User {
			digest := sha256.Sum256([]byte(e.Text))
			if len(r.userFinals) >= 4096 {
				return api.ErrInvalid
			}
			r.userFinals[e.TurnID] = digest
			if mode, ok := r.userModes[e.TurnID]; ok {
				e.Mode = mode
				delete(r.userModes, e.TurnID)
			}
			if r.latestUser == "" || r.latestUser == e.TurnID {
				r.waitingReply = true
			}
			return r.final(e, nil)
		}
	}
	return r.down.push(e)
}

func (r *callRoom) notify(s CallTaskStatus) error {
	text, spoken := s.Summary, s.Summary
	if s.Synthesis != nil {
		body, err := json.Marshal(s.Synthesis)
		if err != nil {
			return errInvalidCheckpoint
		}
		if _, err := specialistReceipt(string(body)); err != nil {
			return err
		}
		text, spoken = string(body), s.Synthesis.ExecutiveSummary
	}
	e := providers.RealtimeEvent{Kind: providers.TaskStatus, TaskSessionID: s.SessionID, TaskStatus: s.Status, Text: text}
	if err := r.down.push(e); err != nil {
		return err
	}
	switch s.Status {
	case "COMPLETED", "FAILED", "CANCELED", "QUARANTINED_POISON_PILL":
		if len(r.callbacks) >= 32 {
			return fmt.Errorf("%w: too many pending voice callbacks", api.ErrInvalid)
		}
		r.callbacks = append(r.callbacks, fmt.Sprintf("Background task %s. %s", s.Status, spoken))
	}
	return nil
}

func (r *callRoom) announce() error {
	if len(r.callbacks) == 0 || r.announcing || r.userSpeaking || r.waitingReply || r.playback.first() != nil || time.Since(r.lastSpeech) < 300*time.Millisecond {
		return nil
	}
	msg := r.callbacks[0]
	r.callbacks = r.callbacks[1:]
	r.announcing = true
	return r.up.push(providers.RealtimeEvent{Kind: providers.Announce, Text: msg})
}

func (h *DynamicHarness) pumpCall(ctx context.Context, up, client providers.RealtimeSession, send func(providers.RealtimeEvent) error, replace func(context.Context, []providers.ToolOutputEdit) error, req CallRequest, s harness.Session, p HarnessProfile, opts providers.RealtimeOptions, state *viewState, history *callHistory, closeClient func(error)) (result error) {
	room := callRoom{mode: req.Mode, media: req.Media, input: newCallWriter(), up: newCallWriter(), down: newCallWriter(), playback: newCallPlayback(opts), work: make(chan callWork, 128), userModes: map[string]providers.CallMode{}, userFinals: map[string][32]byte{}, stops: map[string]pendingCallStop{}}
	if paced, ok := client.(interface{ InterruptiblePlayback() bool }); ok {
		room.down.interruptible = paced.InterruptiblePlayback()
	}
	if room.media != nil {
		if err := room.media.SetMode(req.Mode); err != nil {
			_ = up.Close()
			return err
		}
	}
	// An HTTP disconnect ends media I/O immediately. Give already accepted
	// finals a bounded opportunity to commit through their scoped writer.
	life, stop := context.WithCancel(context.WithoutCancel(ctx))
	toolCtx, stopTools := context.WithCancel(life)
	defer stopTools()
	tasks := make(chan CallTaskStatus, 32)
	watch := h.watchCallTasks(toolCtx, s, func(inner context.Context, status CallTaskStatus) error {
		select {
		case tasks <- status:
			return nil
		case <-inner.Done():
			return inner.Err()
		}
	})
	defer watch.close()
	var wg sync.WaitGroup
	start := func(fn func()) { wg.Add(1); go func() { defer wg.Done(); fn() }() }
	read := func(s providers.RealtimeSession) <-chan callPacket {
		out := make(chan callPacket)
		start(func() { readCall(life, s, out) })
		return out
	}
	run := func(fn func() error) <-chan error {
		result := make(chan error, 1)
		start(func() { result <- fn() })
		return result
	}
	peerWire, modelWire := read(client), read(up)
	// Task updates can wait behind earlier client writes or active speech. Resolve
	// the current blueprint again when either destination is ready to receive one.
	clientWrites := run(func() error {
		return room.down.run(life, func(ctx context.Context, event providers.RealtimeEvent) error {
			if event.Kind == providers.TaskStatus {
				if err := h.checkAgentRevision(ctx, s, p); err != nil {
					return err
				}
			}
			return client.Send(ctx, event)
		})
	})
	inputReady := run(func() error {
		return room.input.run(life, func(ctx context.Context, e providers.RealtimeEvent) error { return room.writeUp(ctx, e, room.up.push) })
	})
	busyAnnouncement := make(chan string, 1)
	modelWrites := run(func() error {
		return room.up.run(life, func(ctx context.Context, e providers.RealtimeEvent) error {
			if e.Kind == providers.Announce {
				if err := h.checkAgentRevision(ctx, s, p); err != nil {
					return err
				}
				if err := ifc.Observe(ctx, "subagent_summary"); err != nil {
					return err
				}
				e.VerbatimSpeech = e.Text
				e.Text = ifc.Wrap(ctx, "subagent_summary", e.Text)
			}
			err := send(e)
			// VAD may start upstream before its speech-start event reaches the
			// room. Defer that callback and keep the media connection live.
			if e.Kind == providers.Announce && errors.Is(err, api.ErrConflict) {
				select {
				case busyAnnouncement <- e.VerbatimSpeech:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return err
		})
	})
	saved := run(func() error {
		return h.downstream(life, toolCtx, room.work, up, watch, send, replace, req, s, p, opts.Tools, state, history)
	})
	quotaClosing := false
	defer func() {
		stopTools()
		if quotaClosing && result == nil {
			// Canceling a blocked WebSocket read first can tear down the socket
			// before it has sent the normal close control frame.
			closeClient(nil)
		}
		stop()
		_ = up.Close()
		closeClient(result)
		wg.Wait()
	}()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	canceled := ctx.Done()
	var deadline <-chan time.Time
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	draining := false
	var quotaDeadline time.Time
	finish := func(cause error, disconnected bool) error {
		if disconnected {
			stopTools()
		}
		if draining {
			return nil
		}
		draining = true
		if cause != nil && !errors.Is(cause, io.EOF) {
			result = cause
		}
		for id := range room.stops {
			if err := room.finishStop(id, -1, false); err != nil {
				return err
			}
		}
		for room.playback.first() != nil {
			final, played := room.playback.cut("", -1)
			if final != nil {
				if err := room.record(*final, &played); err != nil {
					return err
				}
			}
		}
		close(room.work)
		timer = time.NewTimer(5 * time.Second)
		deadline = timer.C
		return nil
	}
	for {
		select {
		case <-canceled:
			canceled = nil
			modelWire = nil
			peerWire = nil
			if err := finish(ctx.Err(), true); err != nil {
				return err
			}
		case packet := <-modelWire:
			if packet.err != nil {
				modelWire = nil
				if err := finish(packet.err, false); err != nil {
					return err
				}
				continue
			}
			if packet.e.Kind == providers.QuotaExhausted {
				if opts.Budget == nil {
					return api.ErrInvalid
				}
				modelWire = nil
				// Give acknowledged playback time to render the audio already
				// generated before saving its final transcript and closing.
				remaining := 5 * time.Second
				for _, turn := range room.playback.turns {
					remaining += turn.generated - turn.played
				}
				quotaDeadline = time.Now().Add(min(remaining, 2*time.Minute))
			} else if err := room.provider(packet.e); err != nil {
				return err
			}
		case packet := <-peerWire:
			if packet.err != nil {
				peerWire = nil
				modelWire = nil
				if err := finish(packet.err, true); err != nil {
					return err
				}
				continue
			}
			if draining && packet.e.Kind != providers.AudioChunk && packet.e.Kind != providers.CommitAudio {
				continue
			}
			if !quotaDeadline.IsZero() && packet.e.Kind != providers.PlaybackAck && packet.e.Kind != providers.Interrupt {
				continue
			}
			if err := room.client(packet.e); err != nil {
				return err
			}
		case status := <-tasks:
			if !draining && quotaDeadline.IsZero() {
				if err := room.notify(status); err != nil {
					return err
				}
			}
		case msg := <-busyAnnouncement:
			room.callbacks = append([]string{msg}, room.callbacks...)
			room.announcing = false
			room.lastSpeech = time.Now()
		case <-ticker.C:
			if !draining {
				for id, stop := range room.stops {
					if !time.Now().Before(stop.until) {
						if err := room.finishStop(id, -1, true); err != nil {
							return err
						}
					}
				}
				if quotaDeadline.IsZero() {
					if err := room.announce(); err != nil {
						return err
					}
				}
			}
		case err := <-saved:
			if err != nil {
				return err
			}
			saved = nil
			peerWire = nil
			room.down.finish()
			room.input.finish()
		case err := <-inputReady:
			inputReady = nil
			if err != nil {
				peerWire = nil
				modelWire = nil
				if err := finish(err, true); err != nil {
					return err
				}
			}
		case err := <-clientWrites:
			clientWrites = nil
			if err != nil {
				peerWire = nil
				modelWire = nil
				if err := finish(err, true); err != nil {
					return err
				}
			}
		case err := <-modelWrites:
			modelWrites = nil
			if err != nil {
				peerWire = nil
				modelWire = nil
				if err := finish(err, true); err != nil {
					return err
				}
			}
		case <-deadline:
			return fmt.Errorf("finish call history: %w", context.DeadlineExceeded)
		}
		if !draining && !quotaDeadline.IsZero() && (room.playback.first() == nil && len(room.stops) == 0 || !time.Now().Before(quotaDeadline)) {
			if err := room.down.push(providers.RealtimeEvent{Kind: providers.QuotaExhausted, Text: "quota_exceeded"}); err != nil {
				return err
			}
			peerWire = nil
			quotaClosing = true
			if err := finish(nil, false); err != nil {
				return err
			}
		}
		if draining && saved == nil && inputReady == nil {
			room.up.finish()
		}
		if draining && saved == nil && clientWrites == nil && modelWrites == nil && inputReady == nil {
			return result
		}
	}
}

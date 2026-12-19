package realtime

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers/internal/model"
	"go.opentelemetry.io/otel/trace"
)

func (s *composedSession) recognize(g *generation, pcm []byte, previous, committed chan struct{}, probe *utteranceProbe) error {
	// New speech cancels assistant generation immediately. An earlier, already
	// recorded user utterance still deserves its transcript, in spoken order.
	if previous != nil {
		select {
		case <-s.ctx.Done():
			close(committed)
			return s.ctx.Err()
		case <-previous:
		}
	}
	asrCtx := s.ctx
	if telemetry.Enabled() {
		asrCtx = trace.ContextWithSpan(s.ctx, trace.SpanFromContext(g.ctx))
	}
	var text string
	var err error
	if probe == nil {
		text, err = s.provider.asr.Transcribe(asrCtx, pcm, s.input.rate)
	} else {
		select {
		case <-probe.done:
			text, err = probe.text, probe.err
		case <-asrCtx.Done():
			err = asrCtx.Err()
		}
	}
	text = strings.TrimSpace(text)
	return s.commitRecognized(g, text, err, previous, committed)
}

func (s *composedSession) recognizeWithText(g *generation, text string, err error, previous, committed chan struct{}) error {
	if previous != nil {
		select {
		case <-s.ctx.Done():
			close(committed)
			return s.ctx.Err()
		case <-previous:
		}
	}
	return s.commitRecognized(g, strings.TrimSpace(text), err, nil, committed)
}

func (s *composedSession) commitRecognized(g *generation, text string, err error, _ chan struct{}, committed chan struct{}) error {
	s.mu.Lock()
	s.recognizing--
	if err != nil {
		close(committed)
		if s.ctx.Err() == nil {
			s.failure = err
			s.wake()
		}
		s.mu.Unlock()
		return err
	}
	if s.ctx.Err() != nil {
		close(committed)
		s.mu.Unlock()
		return context.Canceled
	}
	if text == "" {
		s.enqueue(model.RealtimeEvent{Kind: model.UserTurnDiscarded, Role: api.User, TurnID: g.user})
		if s.active == g {
			s.active = nil
		}
		g.stop(nil)
		close(committed)
		s.mu.Unlock()
		return nil
	}
	if len(text) > maxResponseText {
		close(committed)
		s.mu.Unlock()
		return errors.New("transcript exceeds size limit")
	}
	g.userIndex = len(s.history)
	s.history = append(s.history, textMessage(api.User, text))
	s.enqueue(model.RealtimeEvent{Kind: model.TranscriptFinal, Role: api.User, TurnID: g.user, Text: text})
	close(committed)
	if s.active != g {
		s.mu.Unlock()
		return nil
	}
	if s.requireAck {
		g.ack = make(chan struct{})
	}
	ack := g.ack
	s.mu.Unlock()
	// When negotiated, the coordinator refreshes grants and masked historical
	// tool outputs for this user turn before allowing the next model request.
	if ack != nil {
		select {
		case <-g.ctx.Done():
			return g.ctx.Err()
		case <-ack:
		}
	}
	s.mu.Lock()
	if s.active != g {
		s.mu.Unlock()
		return context.Canceled
	}
	s.newAnswer(g)
	s.mu.Unlock()
	return s.respond(g)
}

func (s *composedSession) publish(ctx context.Context, g *generation, kind model.MediaKind, data []byte, text string) error {
	for {
		s.mu.Lock()
		if s.active != g || ctx.Err() != nil {
			s.mu.Unlock()
			return context.Canceled
		}
		if len(s.queue) < maxEvents-2 {
			a := g.answer
			e := model.RealtimeEvent{Kind: kind, Role: api.Assistant, TurnID: a.id, ResponseID: a.id, Text: text}
			switch kind {
			case model.TranscriptDelta:
				a.text.WriteString(text)
				e.SentenceStart = true
				e.Offset = time.Duration(a.audioBytes) * time.Second / 48000
				a.sentences = append(a.sentences, model.SpokenSentence{Start: e.Offset, Text: text})
			case model.AudioChunk:
				e.Data = slices.Clone(data)
				e.Format = model.MediaFormat{MIME: "audio/pcm", SampleRateHz: 24000, Channels: 1}
				if a.audioBytes == 0 {
					now := time.Now()
					elapsed := now.Sub(g.start)
					a.first = elapsed
					e.TTFA = &elapsed
					if g.span != nil && !g.recordedAudio {
						telemetry.FirstToken(g.span, now)
						telemetry.RecordTTFA(g.ctx, a.first)
						g.recordedAudio = true
					}
				}
				a.audioBytes += int64(len(data))
			}
			s.enqueue(e)
			s.mu.Unlock()
			return nil
		}
		ready := s.changed
		s.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ready:
		}
	}
}

func (s *composedSession) speak(ctx context.Context, g *generation, text string) error {
	if strings.TrimSpace(text) == "" {
		return nil
	}
	first := true
	return s.provider.tts.Synthesize(ctx, text, s.voice, func(chunk []byte) error {
		if len(chunk) == 0 {
			return nil
		}
		// A fast chat model can be several sentences ahead of the speaker.
		// Expose each caption with its first samples, so a barge-in cannot
		// commit words belonging to a sentence that never started playing.
		if first {
			if err := s.publish(ctx, g, model.TranscriptDelta, nil, text); err != nil {
				return err
			}
			first = false
		}
		return s.publish(ctx, g, model.AudioChunk, chunk, "")
	})
}

// Split at punctuation as soon as it arrives. Long, unpunctuated passages
// still reach speech in bounded UTF-8 chunks.
func sentenceEnd(text string) int {
	n := 0
	for i, r := range text {
		n++
		switch r {
		case '.', '?', '!', '\n', '。', '？', '！':
			return i + utf8.RuneLen(r)
		}
		if n == 240 {
			return i + utf8.RuneLen(r)
		}
	}
	return 0
}

func (s *composedSession) respond(g *generation) error {
	s.mu.Lock()
	for len(s.awaiting) > 0 && s.active == g && g.ctx.Err() == nil {
		changed := s.changed
		s.mu.Unlock()
		select {
		case <-g.ctx.Done():
			return g.ctx.Err()
		case <-changed:
		}
		s.mu.Lock()
	}
	if s.active != g {
		s.mu.Unlock()
		return context.Canceled
	}
	req := model.ChatRequest{Messages: slices.Clone(s.history), Tools: slices.Clone(s.tools)}
	if s.mode == model.Video && g.userIndex >= 0 && len(g.frames) > 0 {
		m := &req.Messages[g.userIndex]
		m.Parts = slices.Clone(m.Parts)
		for _, frame := range g.frames {
			m.Parts = append(m.Parts, model.Part{ImageURL: frame})
		}
	}
	// A prior, interrupted response may still have tools running. Its reserved
	// rows only enter model history when every result of the batch is present.
	req.Messages = slices.DeleteFunc(req.Messages, func(m model.Message) bool { return m.Role == "" })
	s.mu.Unlock()

	ctx, cancel := context.WithCancel(g.ctx)
	defer cancel()
	sentences := make(chan string, 4)
	speechDone := make(chan error, 1)
	go func() {
		for {
			select {
			case <-ctx.Done():
				speechDone <- ctx.Err()
				return
			case sentence, open := <-sentences:
				if !open {
					speechDone <- nil
					return
				}
				if err := s.speak(ctx, g, sentence); err != nil {
					cancel()
					speechDone <- err
					return
				}
			}
		}
	}()
	queueSentence := func(text string) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case sentences <- text:
			return nil
		}
	}
	var pending string
	var calls []model.ToolCall
	var reason string
	total := 0
	chatErr := s.provider.chat.Stream(ctx, req, func(delta model.ChatDelta) error {
		if delta.FinishReason != "" {
			reason = delta.FinishReason
		}
		if len(delta.ToolCalls) > 0 {
			calls = slices.Clone(delta.ToolCalls)
		}
		if delta.Text == "" {
			return nil
		}
		total += len(delta.Text)
		if total > maxResponseText {
			return errors.New("composed response exceeds size limit")
		}
		pending += delta.Text
		for {
			end := sentenceEnd(pending)
			if end == 0 {
				return nil
			}
			if err := queueSentence(pending[:end]); err != nil {
				return err
			}
			pending = pending[end:]
		}
	})
	if chatErr == nil && reason != "stop" && reason != "tool_calls" {
		chatErr = errors.New("incomplete composed chat response")
	}
	if chatErr == nil && pending != "" {
		chatErr = queueSentence(pending)
	}
	if chatErr != nil {
		cancel()
	}
	close(sentences)
	speechErr := <-speechDone
	if speechErr != nil && !errors.Is(speechErr, context.Canceled) {
		return speechErr
	}
	if chatErr != nil {
		return chatErr
	}
	if speechErr != nil {
		return speechErr
	}
	return s.finishAnswer(g, calls)
}

func (s *composedSession) announce(g *generation, text string) error {
	for len(text) > 0 {
		n := sentenceEnd(text)
		if n == 0 {
			n = len(text)
		}
		if err := s.speak(g.ctx, g, text[:n]); err != nil {
			return err
		}
		text = text[n:]
	}
	return s.finishAnswer(g, nil)
}

func (s *composedSession) finishAnswer(g *generation, calls []model.ToolCall) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active != g {
		return context.Canceled
	}
	a := g.answer
	event := model.RealtimeEvent{TurnID: a.id, ResponseID: a.id, Role: api.Assistant}
	if a.audioBytes > 0 {
		elapsed := a.first
		event.TTFA = &elapsed
	}
	if len(calls) > 0 {
		if len(s.seenCalls)+len(calls) > 2048 {
			return api.ErrConflict
		}
		for _, c := range calls {
			if c.ID == "" || c.Name == "" || s.seenCalls[c.ID] {
				return errors.New("invalid or reused composed tool call")
			}
			s.seenCalls[c.ID] = true
		}
	}
	if a.text.Len() != 0 {
		if len(s.history) >= maxMessages {
			return api.ErrConflict
		}
		a.index = len(s.history)
		s.history = append(s.history, textMessage(api.Assistant, a.text.String()))
		event.Kind, event.Text = model.TranscriptFinal, a.text.String()
		s.enqueue(event)
	}
	if a.audioBytes > 0 {
		event.Kind, event.Text = model.AudioDone, ""
		s.enqueue(event)
	}
	if len(calls) == 0 {
		s.active = nil
		g.stop(nil)
		return nil
	}
	if len(s.history)+1+len(calls) >= maxMessages {
		return api.ErrConflict
	}
	g.batch = &toolBatch{index: len(s.history), calls: calls, results: make(map[string]string)}
	s.history = append(s.history, make([]model.Message, 1+len(calls))...)
	for _, c := range calls {
		s.pendingCalls[c.ID] = g.batch
	}
	event.Text = ""
	if len(calls) == 1 {
		event.Kind = model.ToolCallReady
		event.ToolCall = &calls[0]
	} else {
		event.Kind = model.ToolBatchReady
		event.ToolCalls = calls
	}
	s.enqueue(event)
	return nil
}

func (s *composedSession) submit(result *model.ToolResult) error {
	if result == nil || result.CallID == "" || !s.seenCalls[result.CallID] {
		return api.ErrInvalid
	}
	b := s.pendingCalls[result.CallID]
	if b == nil {
		return nil
	}
	value := result.ModelOutput()
	if old, ok := b.results[result.CallID]; ok {
		if old != value {
			return api.ErrConflict
		}
		return nil
	}
	b.results[result.CallID] = value
	if len(b.results) != len(b.calls) {
		return nil
	}
	s.history[b.index] = model.Message{Role: api.Assistant, ToolCalls: b.calls}
	for i, c := range b.calls {
		m := textMessage(api.Tool, b.results[c.ID])
		m.ToolCallID = c.ID
		s.history[b.index+1+i] = m
		delete(s.pendingCalls, c.ID)
	}
	g := s.active
	if g == nil || g.batch != b {
		return nil
	}
	g.batch = nil
	s.newAnswer(g)
	s.launch(g, func() error { return s.respond(g) })
	return nil
}

package engine

import (
	"crypto/sha256"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers"
)

// The room goroutine owns playback. Provider completion and audible completion
// are different events when the browser queues synthesized audio.
type callPlayback struct {
	ack    bool
	format providers.MediaFormat
	turns  map[string]*spokenTurn
	closed map[string]closedSpeech
	order  []string
}
type closedSpeech struct {
	digest      [32]byte
	interrupted bool
}

type spokenTurn struct {
	item              providers.RealtimeEvent
	deltas            strings.Builder
	text              string
	final             bool
	generated, played time.Duration
	audioDone         bool
	sentences         []providers.SpokenSentence
}

func newCallPlayback(opts providers.RealtimeOptions) *callPlayback {
	return &callPlayback{ack: opts.PlaybackACK, format: opts.AudioOut, turns: make(map[string]*spokenTurn), closed: make(map[string]closedSpeech)}
}

func (p *callPlayback) first() *spokenTurn {
	if len(p.order) == 0 {
		return nil
	}
	return p.turns[p.order[0]]
}

func (p *callPlayback) remove(id string, outcome closedSpeech) {
	delete(p.turns, id)
	p.closed[id] = outcome
	for i, v := range p.order {
		if v == id {
			p.order = append(p.order[:i], p.order[i+1:]...)
			break
		}
	}
}

func audioDuration(e providers.RealtimeEvent, fallback providers.MediaFormat) (time.Duration, error) {
	f := e.Format
	if f.SampleRateHz == 0 {
		f.SampleRateHz = fallback.SampleRateHz
	}
	if f.Channels == 0 {
		f.Channels = fallback.Channels
	}
	if f.MIME == "" {
		f.MIME = fallback.MIME
	}
	width := 2
	switch f.MIME {
	case "", "audio/pcm", "audio/pcm16", "audio/l16":
		if f.SampleRateHz == 0 {
			f.SampleRateHz = 24000
		}
	case "audio/pcmu", "audio/pcma", "audio/g711_ulaw", "audio/g711_alaw":
		width = 1
		if f.SampleRateHz == 0 {
			f.SampleRateHz = 8000
		}
	default:
		return 0, fmt.Errorf("%w: unknown call audio format", api.ErrInvalid)
	}
	if f.Channels == 0 {
		f.Channels = 1
	}
	if f.Channels < 1 || f.Channels > 8 || f.SampleRateHz < 1 || f.SampleRateHz > 192000 || len(e.Data)%(width*f.Channels) != 0 {
		return 0, api.ErrInvalid
	}
	return time.Second * time.Duration(len(e.Data)/(width*f.Channels)) / time.Duration(f.SampleRateHz), nil
}

func (p *callPlayback) observe(e providers.RealtimeEvent) (bool, *providers.RealtimeEvent, error) {
	if e.TurnID == "" {
		return false, nil, fmt.Errorf("%w: assistant item missing", api.ErrInvalid)
	}
	if closed, ok := p.closed[e.TurnID]; ok {
		if e.Kind == providers.TranscriptFinal && !closed.interrupted && closed.digest != sha256.Sum256([]byte(e.Text)) {
			return false, nil, api.ErrConflict
		}
		return false, nil, nil
	}
	t := p.turns[e.TurnID]
	if t == nil && e.Kind == providers.AudioDone {
		// Native multimodal providers can end a tool-only or empty turn.
		return true, nil, nil
	}
	if t == nil {
		if len(p.closed) >= 4096 || len(p.order) >= 16 {
			return false, nil, fmt.Errorf("%w: call item limit", api.ErrInvalid)
		}
		t = &spokenTurn{item: providers.RealtimeEvent{Kind: providers.TranscriptFinal, Role: api.Assistant, TurnID: e.TurnID, ResponseID: e.ResponseID, ContentIndex: e.ContentIndex, Mode: e.Mode}}
		p.turns[e.TurnID] = t
		p.order = append(p.order, e.TurnID)
	}
	if e.TTFA != nil && t.item.TTFA == nil {
		elapsed := *e.TTFA
		t.item.TTFA = &elapsed
	}
	if t.item.ResponseID == "" {
		t.item.ResponseID = e.ResponseID
	}
	forward := true
	switch e.Kind {
	case providers.AudioChunk:
		if t.generated == 0 {
			t.item.ContentIndex = e.ContentIndex
		}
		d, err := audioDuration(e, p.format)
		if err != nil {
			return false, nil, err
		}
		if t.generated+d > 10*time.Minute {
			return false, nil, api.ErrInvalid
		}
		t.generated += d
	case providers.AudioDone:
		t.audioDone = true
	case providers.TranscriptDelta:
		if !utf8.ValidString(e.Text) || t.deltas.Len()+len(e.Text) > 256<<10 {
			return false, nil, api.ErrInvalid
		}
		t.deltas.WriteString(e.Text)
		if e.SentenceStart {
			if e.Offset < 0 || e.Offset > t.generated+time.Millisecond || len(t.sentences) >= 4096 || len(t.sentences) > 0 && e.Offset < t.sentences[len(t.sentences)-1].Start {
				return false, nil, api.ErrInvalid
			}
			t.sentences = append(t.sentences, providers.SpokenSentence{Start: e.Offset, Text: e.Text})
		}
	case providers.TranscriptFinal:
		if !utf8.ValidString(e.Text) || len(e.Text) > 256<<10 {
			return false, nil, api.ErrInvalid
		}
		t.text = e.Text
		t.final = true
		forward = false
	}
	return forward, p.complete(t), nil
}

func (p *callPlayback) played(e providers.RealtimeEvent) *providers.RealtimeEvent {
	t := p.turns[e.TurnID]
	if t == nil || e.Offset < 0 {
		return nil
	}
	t.played = max(t.played, min(e.Offset, t.generated))
	return p.complete(t)
}

func (p *callPlayback) complete(t *spokenTurn) *providers.RealtimeEvent {
	if !t.final {
		return nil
	}
	// Millisecond acknowledgments cannot encode a fractional final sample.
	if p.ack && t.generated > 0 && (!t.audioDone || t.played.Truncate(time.Millisecond) < t.generated.Truncate(time.Millisecond)) {
		return nil
	}
	e := t.item
	e.Text = t.text
	p.remove(e.TurnID, closedSpeech{digest: sha256.Sum256([]byte(e.Text))})
	return &e
}

// cut returns a final for the first audible item, or the explicitly named one.
// A client VAD and server VAD for the same interruption share the tombstone.
func (p *callPlayback) cut(id string, offset time.Duration) (*providers.RealtimeEvent, time.Duration) {
	var t *spokenTurn
	if id == "" {
		t = p.first()
	} else {
		t = p.turns[id]
	}
	if t == nil {
		return nil, 0
	}
	p.remove(t.item.TurnID, closedSpeech{interrupted: true})
	return t.prefix(offset)
}

func (t *spokenTurn) prefix(offset time.Duration) (*providers.RealtimeEvent, time.Duration) {
	if offset >= 0 {
		t.played = max(t.played, min(offset, t.generated))
	}
	text := t.text
	if !t.final {
		text = t.deltas.String()
	}
	prefix := spokenPrefix(text, t.played, t.generated)
	if len(t.sentences) > 0 {
		prefix = providers.SentencePrefix(t.sentences, t.generated, t.played)
	}
	e := t.item
	prefix = strings.TrimSpace(prefix)
	if prefix != "" {
		prefix += " "
	}
	e.Text = prefix + "[interrupted]"
	e.Offset = t.played
	return &e, t.played
}

func spokenPrefix(text string, played, total time.Duration) string {
	if total <= 0 || played <= 0 {
		return ""
	}
	if played >= total {
		return text
	}
	runes := []rune(text)
	n := int(int64(len(runes)) * int64(played/time.Microsecond) / max(int64(1), int64(total/time.Microsecond)))
	return string(runes[:min(n, len(runes))])
}

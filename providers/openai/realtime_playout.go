package openai

import (
	"context"
	"crypto/sha256"
	"errors"
	"time"

	"github.com/coder/websocket/wsjson"
	"github.com/lamp-agent/lampos/pkg/boundary"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers/internal/model"
	"go.opentelemetry.io/otel/trace"
)

// Retain recent assistant audio parts even after response.done: generation
// can finish while the browser still has several seconds queued for playback.
type audioPart struct {
	item, response string
	index          int
	bytes          int64
	audio          bool
	truncatedMS    int64
	transcript     *boundary.DegenerationBreaker
}

type cancelRequest struct{ eventID, response string }

type realtimePlayout struct {
	active     string
	started    time.Time
	parts      [32]audioPart
	nextPart   int
	cancels    [32]cancelRequest
	nextCancel int
}

func (p *realtimePlayout) part(item string, index int) *audioPart {
	for i := range p.parts {
		if p.parts[i].item == item && p.parts[i].index == index {
			return &p.parts[i]
		}
	}
	return nil
}

func (p *realtimePlayout) cancelled(response string) bool {
	if response != "" {
		for _, c := range p.cancels {
			if c.response == response {
				return true
			}
		}
	}
	return false
}

func (s *realtimeSession) cancelRace(w upstreamEvent) bool {
	if w.Error.Code != "response_cancel_not_active" || w.Error.EventID == "" {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, request := range s.playout.cancels {
		if request.eventID == w.Error.EventID {
			return true
		}
	}
	return false
}

func (s *realtimeSession) recordPart(e *model.RealtimeEvent, audio bool) error {
	if e.TurnID == "" || e.ContentIndex < 0 {
		return errors.New("invalid assistant content identity")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	p := &s.playout
	part := p.part(e.TurnID, e.ContentIndex)
	if part == nil {
		part = &p.parts[p.nextPart]
		p.nextPart = (p.nextPart + 1) % len(p.parts)
		*part = audioPart{item: e.TurnID, response: e.ResponseID, index: e.ContentIndex, truncatedMS: -1}
	} else if part.response != "" && e.ResponseID != "" && part.response != e.ResponseID {
		return errors.New("realtime audio item changed response identity")
	} else if part.response == "" {
		part.response = e.ResponseID
	}
	part.audio = part.audio || audio
	part.bytes += int64(len(e.Data))
	if e.Kind == model.TranscriptDelta {
		if part.transcript == nil {
			part.transcript = new(boundary.DegenerationBreaker)
		}
		if err := part.transcript.Feed(e.Text); err != nil {
			return err
		}
	}
	if e.Kind == model.AudioChunk && e.ResponseID != "" && e.ResponseID == p.active && !p.started.IsZero() {
		now := time.Now()
		elapsed := now.Sub(p.started)
		e.TTFA = &elapsed
		p.started = time.Time{}
		if s.responses != nil {
			if span := s.responses[sha256.Sum256([]byte(e.ResponseID))]; span != nil {
				telemetry.FirstToken(span, now)
				telemetry.RecordTTFA(trace.ContextWithSpan(s.callCtx, span), elapsed)
			}
		}
	}
	return nil
}

func (s *realtimeSession) interrupt(ctx context.Context, e model.RealtimeEvent) error {
	if e.Offset < 0 || e.ContentIndex < 0 {
		return errors.New("negative audio playout position")
	}
	s.mu.Lock()
	p := &s.playout
	response := e.ResponseID
	endMS := e.Offset.Milliseconds()
	truncate := false
	if e.TurnID != "" {
		part := p.part(e.TurnID, e.ContentIndex)
		if part == nil || (part.response != "" && response != "" && response != part.response) {
			s.mu.Unlock()
			return errors.New("interrupt does not refer to a known assistant audio part")
		}
		if response == "" {
			response = part.response
		}
		truncate = part.audio && !e.CancelOnly
		if truncate {
			bytesPerSecond := int64(s.audioOut.SampleRateHz)
			if s.audioOut.MIME == "audio/pcm" {
				bytesPerSecond *= 2
			}
			endMS = min(endMS, part.bytes*1000/bytesPerSecond)
			// Barge-in may be reported by both local playback and server VAD.
			// Repeated acknowledgments must never extend already truncated audio.
			truncate = part.truncatedMS < 0 || endMS < part.truncatedMS
			if truncate {
				part.truncatedMS = endMS
			}
		}
	} else if response == "" {
		response = p.active
	}
	_, finished := s.completed[sha256.Sum256([]byte(response))]
	// Item-only updates for compatible peers may lack a response ID. Never
	// cancel a newer response in the default conversation for an old item.
	cancel := !finished && !p.cancelled(response) && (response != "" || e.TurnID == "")
	eventID := ""
	if cancel {
		eventID = s.nextHistoryID()
		p.cancels[p.nextCancel] = cancelRequest{eventID: eventID, response: response}
		p.nextCancel = (p.nextCancel + 1) % len(p.cancels)
	}
	s.mu.Unlock()
	if cancel {
		wire := object{"type": "response.cancel", "event_id": eventID}
		if response != "" {
			wire["response_id"] = response
		}
		if err := wsjson.Write(ctx, s.conn, wire); err != nil {
			return err
		}
	}
	if truncate {
		return wsjson.Write(ctx, s.conn, object{"type": "conversation.item.truncate", "item_id": e.TurnID,
			"content_index": e.ContentIndex, "audio_end_ms": endMS})
	}
	return nil
}

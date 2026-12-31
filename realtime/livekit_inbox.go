package realtime

import (
	"context"
	"encoding/json"
	"io"
	"slices"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/providers"
)

const (
	liveKitControlLimit = 32
	// Bound latency as well as memory. Opus packets need not be 20 ms long.
	liveKitAudioWindow = 400 * time.Millisecond
	liveKitAudioBytes  = liveKitSampleRate * 2 * int(liveKitAudioWindow/time.Millisecond) / 1000
)

type liveKitInput struct {
	packet LiveKitPacket
	order  uint64
	at     time.Time
	kind   string
	turn   string
}

// Each track has its own budget. Arrival order is retained across tracks for
// audio.commit and mode changes. Playback and interruptions can skip buffered
// media, but cannot overtake an earlier control.
type liveKitInbox struct {
	mu         sync.Mutex
	wake       chan struct{}
	order      uint64
	controls   []liveKitInput
	audio      []liveKitInput
	audioBytes int
	video      liveKitInput
	image      liveKitImage
}

func newLiveKitInbox() *liveKitInbox {
	return &liveKitInbox{wake: make(chan struct{}, 1)}
}

func (q *liveKitInbox) enqueue(p LiveKitPacket, now time.Time) bool {
	input := liveKitInput{packet: p, at: now}
	if p.Data != nil {
		// Only a scheduling hint. The gateway still decodes and validates
		// each control against the actual managed-call protocol.
		var header struct {
			Type string
			Turn string `json:"turn_id"`
		}
		if json.Unmarshal(p.Data, &header) == nil {
			input.kind, input.turn = header.Type, header.Turn
			if header.Type == "client.set_mode" {
				q.image.reset()
			}
		}
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.order++
	input.order = q.order
	switch p.Media.Kind {
	case providers.AudioChunk:
		q.audio = append(q.audio, input)
		q.audioBytes += len(p.Media.Data)
		q.trimAudio(now)
	case providers.VideoFrame, providers.ScreenFrame:
		// Do not replace a pending frame across a commit boundary.
		if q.video.order != 0 && slices.ContainsFunc(q.controls, func(c liveKitInput) bool {
			return c.order > q.video.order && (c.kind == "audio.commit" || c.kind == "client.set_mode")
		}) {
			return true
		}
		q.video = input
	default:
		// Multiple track failures during renegotiation request the same
		// fallback. Keep at most one hint and never displace call controls.
		if p.VisionUnavailable && (len(q.controls) >= liveKitControlLimit || slices.ContainsFunc(q.controls, func(c liveKitInput) bool {
			return c.packet.VisionUnavailable
		})) {
			return true
		}
		if n := len(q.controls); n > 0 {
			prev := &q.controls[n-1]
			if (input.kind == "client.playback" && prev.kind == input.kind && prev.turn == input.turn) ||
				(input.kind == "client.ready" && prev.kind == input.kind) {
				*prev = input
				return true
			}
		}
		if len(q.controls) >= liveKitControlLimit {
			// Never drop a semantic boundary. Only a flood of distinct,
			// non-replaceable controls can exhaust the reserved lane.
			i := slices.IndexFunc(q.controls, func(item liveKitInput) bool {
				return item.kind == "client.playback" || item.packet.VisionUnavailable
			})
			if i < 0 {
				return input.kind == "client.playback"
			}
			q.controls = slices.Delete(q.controls, i, i+1)
		}
		q.controls = append(q.controls, input)
	}
	select {
	case q.wake <- struct{}{}:
	default:
	}
	return true
}

func (q *liveKitInbox) trimAudio(now time.Time) {
	for len(q.audio) > 0 && (q.audioBytes > liveKitAudioBytes || len(q.audio) > 160 ||
		now.Sub(q.audio[0].at) > liveKitAudioWindow) {
		q.popAudio()
	}
}

func (q *liveKitInbox) popAudio() LiveKitPacket {
	p := q.audio[0].packet
	q.audioBytes -= len(p.Media.Data)
	q.audio[0] = liveKitInput{}
	if len(q.audio) == 1 {
		q.audio = q.audio[:0]
	} else {
		q.audio = q.audio[1:]
	}
	return p
}

func (q *liveKitInbox) pop(now time.Time) (LiveKitPacket, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.trimAudio(now)
	if q.video.order != 0 && now.Sub(q.video.at) > 2*time.Second {
		q.video = liveKitInput{}
	}
	if len(q.controls) > 0 {
		c := q.controls[0]
		if c.kind == "client.playback" || c.kind == "client.barge_in" ||
			((len(q.audio) == 0 || c.order < q.audio[0].order) && (q.video.order == 0 || c.order < q.video.order)) {
			q.controls[0] = liveKitInput{}
			if len(q.controls) == 1 {
				q.controls = q.controls[:0]
			} else {
				q.controls = q.controls[1:]
			}
			return c.packet, true
		}
	}
	if q.video.order != 0 && (len(q.audio) == 0 || q.video.order < q.audio[0].order) {
		p := q.video.packet
		q.video = liveKitInput{}
		return p, true
	}
	if len(q.audio) > 0 {
		return q.popAudio(), true
	}
	return LiveKitPacket{}, false
}

func (q *liveKitInbox) receive(ctx, life context.Context) (LiveKitPacket, error) {
	for {
		if ctx.Err() != nil {
			return LiveKitPacket{}, ctx.Err()
		}
		if life.Err() != nil {
			return LiveKitPacket{}, io.EOF
		}
		if p, ok := q.pop(time.Now()); ok {
			return p, nil
		}
		select {
		case <-ctx.Done():
		case <-life.Done():
		case <-q.wake:
		}
	}
}

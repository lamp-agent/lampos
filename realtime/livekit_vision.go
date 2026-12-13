package realtime

import (
	"encoding/binary"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/providers"
)

// The optional JPEG fallback shares the room and the participant fence with
// audio. Each reliable packet fits below the SFU's data packet ceiling. Payload
// header: uint32 frame ID (big endian), source (1 camera / 2 screen), zero-based
// part number, number of parts. Only one bounded, in-order frame is assembled.
const (
	LiveKitVisionTopic = "lamp.jpeg.v1"
	liveKitPartBytes   = 12 << 10
	liveKitPartLimit   = 16
	liveKitHeaderBytes = 7
)

type liveKitImage struct {
	mu                  sync.Mutex
	frame               uint32
	source, next, parts byte
	started             time.Time
	data                []byte
}

func (img *liveKitImage) reset() {
	img.mu.Lock()
	defer img.mu.Unlock()
	img.data = nil
}

func (img *liveKitImage) append(p []byte, now time.Time) (LiveKitPacket, bool) {
	if len(p) <= liveKitHeaderBytes || len(p) > liveKitPartBytes+liveKitHeaderBytes {
		return LiveKitPacket{}, false
	}
	frame, source, part, parts := binary.BigEndian.Uint32(p), p[4], p[5], p[6]
	payload := p[liveKitHeaderBytes:]
	if (source != 1 && source != 2) || parts == 0 || parts > liveKitPartLimit || part >= parts ||
		(part+1 < parts && len(payload) != liveKitPartBytes) {
		return LiveKitPacket{}, false
	}
	img.mu.Lock()
	defer img.mu.Unlock()
	if part == 0 {
		if !img.started.IsZero() && now.Sub(img.started) < time.Second {
			return LiveKitPacket{}, false
		}
		img.started, img.frame, img.source, img.next, img.parts = now, frame, source, 0, parts
		img.data = make([]byte, 0, int(parts)*liveKitPartBytes)
	}
	if img.data == nil || now.Sub(img.started) >= time.Second || img.frame != frame ||
		img.source != source || img.next != part || img.parts != parts {
		return LiveKitPacket{}, false
	}
	img.data = append(img.data, payload...)
	img.next++
	if img.next != parts {
		return LiveKitPacket{}, false
	}
	jpeg := img.data
	img.data = nil
	header, err := InspectVisionFrame(jpeg, "image/jpeg")
	if err != nil {
		return LiveKitPacket{}, false
	}
	if w, h := header.Dimensions(); max(w, h) > maxVisionEdge {
		return LiveKitPacket{}, false
	}
	kind := providers.VideoFrame
	if source == 2 {
		kind = providers.ScreenFrame
	}
	return LiveKitPacket{Media: providers.RealtimeEvent{
		Kind: kind, Data: jpeg, Format: providers.MediaFormat{MIME: "image/jpeg"},
	}}, true
}

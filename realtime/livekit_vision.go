package realtime

import (
	"context"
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
	LiveKitVisionTopic  = "lamp.jpeg.v1"
	LiveKitReceiptTopic = "lamp.frame.v1"
	liveKitPartBytes    = 12 << 10
	liveKitPartLimit    = 16
	liveKitHeaderBytes  = 7
)

// A receipt contains the source (camera/screen), codec (VP8/JPEG), and
// big-endian JPEG frame ID. Zero in a VP8 heartbeat carries no frame ID.
type liveKitVisionReceipt [6]byte

// LiveKitVisionReporter optionally notifies a sender that the gateway
// sampled a frame. Transports without it retain the original handshake.
type LiveKitVisionReporter interface {
	QueueVisionReceipt(providers.MediaKind, uint64)
}

// QueueVisionReceipt runs under the sampler lock. Keep at most one recent
// receipt, without waiting for an SFU connection or blocking media input.
func (t *liveKitTransport) QueueVisionReceipt(kind providers.MediaKind, sequence uint64) {
	if t.ctx.Err() != nil || (kind != providers.VideoFrame && kind != providers.ScreenFrame) {
		return
	}
	receipt := liveKitVisionReceipt{1, 1}
	if kind == providers.ScreenFrame {
		receipt[0] = 2
	}
	if sequence > 0 {
		receipt[1] = 2
		binary.BigEndian.PutUint32(receipt[2:], uint32(sequence-1))
	}
	select {
	case <-t.receipts:
	default:
	}
	select {
	case t.receipts <- receipt:
	default:
	}
}

func (t *liveKitTransport) sendVisionReceipts() {
	defer t.wg.Done()
	for {
		select {
		case <-t.ctx.Done():
			return
		case receipt := <-t.receipts:
			// On loss, an active VP8 sender produces another heartbeat and
			// a sampled sender retries the current view. Do not queue behind
			// a signaling outage or compete with reliable audio controls.
			ctx, cancel := context.WithTimeout(t.ctx, 250*time.Millisecond)
			_ = t.publishPacket(ctx, LiveKitReceiptTopic, receipt[:], false)
			cancel()
		}
	}
}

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
		// The gateway strips this transport-only marker at the sampler.
		// A zero sequence is reserved for decoded VP8 tracks.
		Kind: kind, Sequence: uint64(frame) + 1, Data: jpeg, Format: providers.MediaFormat{MIME: "image/jpeg"},
	}}, true
}

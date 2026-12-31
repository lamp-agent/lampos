package calls

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/realtime"
)

const (
	callPCMRate     = 24000
	maxTurnPCM      = 120 * callPCMRate * 2
	maxPendingMedia = 8
	maxPendingPCM   = 2 * maxTurnPCM
)

type speakerTurn struct {
	id   string
	role api.Role
}
type turnMedia struct {
	start         int64
	mode          providers.CallMode
	startObserved bool
	pcm, frame    []byte
	sealed        bool
	planned       bool
	archiveBytes  int
}

type Media struct {
	frameMu           sync.Mutex
	mu                sync.Mutex
	owner             api.Scope
	sessionID, callID string
	mode              providers.CallMode
	archive           artifacts.CallStore
	WarmSpeech        realtime.SpeechWarmup
	vision            realtime.VisionFrameBuffer
	visionReceipt     func(providers.MediaKind, uint64)
	Now               func() time.Time
	// Offsets in the call-wide 24 kHz PCM input stream. Retain a bounded
	// look-back for asynchronous VAD notifications.
	input          []byte
	base, lastEnd  int64
	commits        []int64
	turns          map[speakerTurn]*turnMedia
	pendingBytes   int
	framePositions [3]struct {
		at     time.Time
		offset int64
	}
	saved map[speakerTurn][]api.Attachment
	order []speakerTurn
}

func NewMedia(owner api.Scope, sessionID, callID string, mode providers.CallMode, syncContext bool, store artifacts.Store) *Media {
	m := &Media{owner: owner, sessionID: sessionID, callID: callID, mode: mode, Now: time.Now}
	if syncContext {
		m.archive, _ = store.(artifacts.CallStore)
		m.turns = make(map[speakerTurn]*turnMedia)
		m.saved = make(map[speakerTurn][]api.Attachment)
	}
	return m
}

func (m *Media) SetMode(mode providers.CallMode) error {
	if mode != providers.Video && mode != providers.Voice {
		return api.ErrInvalid
	}
	m.frameMu.Lock()
	defer m.frameMu.Unlock()
	m.mu.Lock()
	defer m.mu.Unlock()
	if mode != m.mode {
		m.vision.Reset()
		clear(m.framePositions[:])
	}
	m.mode = mode
	return nil
}

func validCallPCM(e providers.RealtimeEvent) bool {
	f := e.Format
	return len(e.Data) > 0 && len(e.Data)%2 == 0 && len(e.Data) <= maxAudioBytes &&
		(f.MIME == "" || f.MIME == "audio/pcm" || f.MIME == "audio/pcm16") &&
		(f.SampleRateHz == 0 || f.SampleRateHz == callPCMRate) && (f.Channels == 0 || f.Channels == 1)
}

func (m *Media) Input(ctx context.Context, e providers.RealtimeEvent) (providers.RealtimeEvent, bool, error) {
	if err := ctx.Err(); err != nil {
		return providers.RealtimeEvent{}, false, err
	}
	if e.Kind == providers.VideoFrame || e.Kind == providers.ScreenFrame {
		return m.inputFrame(ctx, e)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	switch e.Kind {
	case providers.AudioChunk:
		if !validCallPCM(e) {
			return providers.RealtimeEvent{}, false, api.ErrInvalid
		}
		if m.archive != nil {
			if len(m.input)+len(e.Data) > maxTurnPCM {
				// Slide by at least one second to avoid a full copy per packet.
				drop := max(len(e.Data), callPCMRate*2)
				copy(m.input, m.input[drop:])
				m.input = m.input[:len(m.input)-drop]
				m.base += int64(drop)
			}
			m.input = append(m.input, e.Data...)
		}
	case providers.CommitAudio:
		if m.archive != nil {
			end := m.base + int64(len(m.input))
			if end > m.lastEnd && (len(m.commits) == 0 || m.commits[len(m.commits)-1] != end) {
				if len(m.commits) >= maxPendingMedia {
					return providers.RealtimeEvent{}, false, api.ErrInvalid
				}
				m.commits = append(m.commits, end)
			}
		}
	}
	return e, true, nil
}

func (m *Media) inputFrame(ctx context.Context, e providers.RealtimeEvent) (providers.RealtimeEvent, bool, error) {
	// Serialize only the vision producer and mode changes. VAD, playback and
	// turn commits remain independent while the frame is being decoded.
	m.frameMu.Lock()
	defer m.frameMu.Unlock()
	m.mu.Lock()
	mode, offset := m.mode, m.base+int64(len(m.input))
	m.mu.Unlock()
	if mode != providers.Video {
		return providers.RealtimeEvent{}, false, api.ErrForbidden
	}
	frame, status, err := m.vision.Sample(m.Now(), e.Kind, e.Format.MIME, e.Data)
	if m.visionReceipt != nil && e.Sequence > 0 && errors.Is(err, api.ErrInvalid) {
		// The JPEG header may be intact while its entropy data is corrupt.
		// Drop the optional frame without a receipt. The sender retries a
		// fresh sample and the independent microphone stays usable.
		return providers.RealtimeEvent{}, false, nil
	}
	if err != nil || status == realtime.FrameSkipped {
		return providers.RealtimeEvent{}, false, err
	}
	if err := ctx.Err(); err != nil {
		return providers.RealtimeEvent{}, false, err
	}
	if m.visionReceipt != nil {
		m.visionReceipt(e.Kind, e.Sequence)
	}
	e.Sequence = 0
	if status == realtime.FrameUnchanged {
		return providers.RealtimeEvent{}, false, nil
	}
	e.Data, e.Format = frame.JPEG, providers.MediaFormat{MIME: "image/jpeg"}
	if m.archive != nil {
		m.mu.Lock()
		copy(m.framePositions[:2], m.framePositions[1:])
		m.framePositions[2].at, m.framePositions[2].offset = frame.At, offset
		m.mu.Unlock()
	}
	return e, true, nil
}

func (m *Media) turn(key speakerTurn) (*turnMedia, error) {
	if t := m.turns[key]; t != nil {
		return t, nil
	}
	if len(m.turns) >= maxPendingMedia || key.id == "" || len(key.id) > 255 {
		return nil, api.ErrInvalid
	}
	t := &turnMedia{start: max(m.lastEnd, m.base)}
	m.turns[key] = t
	return t, nil
}

func pcmOffset(d time.Duration) int64 {
	// Composed VAD boundaries can fall between milliseconds. Round to the
	// nearest PCM sample, including duration values truncated to nanoseconds.
	whole := int64(d/time.Second) * callPCMRate
	partial := (int64(d%time.Second)*callPCMRate + int64(time.Second)/2) / int64(time.Second)
	return (whole + partial) * 2
}

func (m *Media) sealUser(t *turnMedia, offset time.Duration) error {
	if t.sealed {
		return nil
	}
	end := m.base + int64(len(m.input))
	if offset > 0 {
		end = pcmOffset(offset)
	} else if len(m.commits) > 0 {
		end = m.commits[0]
	}
	if t.start < m.base || end < t.start || end > m.base+int64(len(m.input)) || end-t.start > maxTurnPCM ||
		int64(m.pendingBytes)+end-t.start > maxPendingPCM {
		return fmt.Errorf("%w: call audio archive bounds", api.ErrInvalid)
	}
	t.pcm = bytes.Clone(m.input[t.start-m.base : end-m.base])
	m.pendingBytes += len(t.pcm)
	m.lastEnd = max(m.lastEnd, end)
	for len(m.commits) > 0 && m.commits[0] <= end {
		m.commits = m.commits[1:]
	}
	// Keep the unread suffix in place for the next turn.
	m.input = m.input[end-m.base:]
	m.base = end
	if m.mode == providers.Video && t.mode == providers.Video {
		// Asynchronous VAD can report an earlier turn after new video arrives.
		// Never associate a frame from beyond that turn's audio boundary.
		for i := len(m.framePositions) - 1; i >= 0; i-- {
			pos := m.framePositions[i]
			if !pos.at.IsZero() && pos.offset <= end {
				if f, ok := m.vision.LatestAt(pos.at); ok {
					t.frame = f.JPEG
				}
				break
			}
		}
	}
	t.sealed = true
	return nil
}

func (m *Media) Observe(e providers.RealtimeEvent) error {
	if m.WarmSpeech != nil {
		m.WarmSpeech(e.Kind, e.Role, e.TurnID)
	}
	if m.archive == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	role := e.Role
	switch e.Kind {
	case providers.UserTurnDiscarded:
		if role != api.User || e.TurnID == "" {
			return api.ErrInvalid
		}
		key := speakerTurn{e.TurnID, role}
		if t := m.turns[key]; t != nil {
			m.pendingBytes -= len(t.pcm)
			delete(m.turns, key)
		}
		return nil
	case providers.SpeechStart, providers.SpeechEnd:
		role = api.User
	case providers.AudioChunk:
		role = api.Assistant
	case providers.TranscriptFinal:
		if role != api.User && role != api.Assistant {
			return api.ErrInvalid
		}
	default:
		return nil
	}
	if e.TurnID == "" {
		return nil
	}
	key := speakerTurn{e.TurnID, role}
	if _, ok := m.saved[key]; ok {
		return nil
	}
	t, err := m.turn(key)
	if err != nil {
		return err
	}
	mode := e.Mode
	if mode != providers.Video && mode != providers.Voice {
		mode = m.mode
	}
	if !t.startObserved {
		t.mode = mode
	}
	switch e.Kind {
	case providers.SpeechStart:
		t.startObserved = true
		if !t.sealed && e.Offset > 0 {
			t.start = max(m.base, pcmOffset(e.Offset))
		}
	case providers.SpeechEnd:
		return m.sealUser(t, e.Offset)
	case providers.TranscriptFinal:
		if role == api.User {
			if !t.startObserved && mode == providers.Voice {
				t.frame = nil
			}
			return m.sealUser(t, 0)
		}
	case providers.AudioChunk:
		if t.sealed {
			return nil
		}
		// Provider deltas can cover more than the public socket's one-second
		// input limit. The format and total turn bound still apply.
		if len(e.Data)%2 != 0 || (e.Format.MIME != "" && e.Format.MIME != "audio/pcm" && e.Format.MIME != "audio/pcm16") ||
			(e.Format.SampleRateHz != 0 && e.Format.SampleRateHz != callPCMRate) || (e.Format.Channels != 0 && e.Format.Channels != 1) ||
			len(e.Data) > maxTurnPCM-len(t.pcm) || len(e.Data) > maxPendingPCM-m.pendingBytes {
			return api.ErrInvalid
		}
		t.pcm = append(t.pcm, e.Data...)
		m.pendingBytes += len(e.Data)
	}
	return nil
}

func WAV(pcm []byte) []byte {
	wav := make([]byte, 44+len(pcm))
	copy(wav, "RIFF")
	binary.LittleEndian.PutUint32(wav[4:], uint32(len(wav)-8))
	copy(wav[8:], "WAVEfmt ")
	binary.LittleEndian.PutUint32(wav[16:], 16)
	binary.LittleEndian.PutUint16(wav[20:], 1)
	binary.LittleEndian.PutUint16(wav[22:], 1)
	binary.LittleEndian.PutUint32(wav[24:], callPCMRate)
	binary.LittleEndian.PutUint32(wav[28:], callPCMRate*2)
	binary.LittleEndian.PutUint16(wav[32:], 2)
	binary.LittleEndian.PutUint16(wav[34:], 16)
	copy(wav[36:], "data")
	binary.LittleEndian.PutUint32(wav[40:], uint32(len(pcm)))
	copy(wav[44:], pcm)
	return wav
}

func (m *Media) Attachments(ctx context.Context, id string, role api.Role, played *time.Duration) ([]api.Attachment, error) {
	if m.archive == nil {
		return nil, nil
	}
	s := artifacts.CallScope{Owner: m.owner, SessionID: m.sessionID, CallID: m.callID, TurnID: id, Role: role}
	if err := s.Validate(); err != nil {
		return nil, err
	}
	key := speakerTurn{id, role}
	m.mu.Lock()
	if refs, ok := m.saved[key]; ok {
		m.mu.Unlock()
		return append([]api.Attachment(nil), refs...), nil
	}
	t := m.turns[key]
	if t == nil {
		m.mu.Unlock()
		return nil, nil
	}
	length := len(t.pcm)
	if played != nil && role == api.Assistant {
		if *played < 0 {
			m.mu.Unlock()
			return nil, api.ErrInvalid
		}
		length = int(min(int64(length), pcmOffset(*played)))
	}
	if t.planned && t.archiveBytes != length {
		m.mu.Unlock()
		return nil, api.ErrConflict
	}
	t.sealed, t.planned, t.archiveBytes = true, true, length
	pcm, frame := t.pcm[:length], t.frame
	m.mu.Unlock()
	var refs []api.Attachment
	put := func(mime string, raw []byte) error {
		ref, err := m.archive.PutCall(ctx, s, mime, raw)
		if err != nil {
			return err
		}
		refs = append(refs, api.Attachment{URI: ref.URI, MIME: ref.MIME})
		return nil
	}
	if len(pcm) > 0 {
		if err := put("audio/wav", WAV(pcm)); err != nil {
			return nil, err
		}
	}
	if len(frame) > 0 {
		if err := put("image/jpeg", frame); err != nil {
			return nil, err
		}
	}
	m.mu.Lock()
	if _, ok := m.saved[key]; !ok {
		m.saved[key] = append([]api.Attachment(nil), refs...)
		m.order = append(m.order, key)
		if len(m.order) > 64 {
			delete(m.saved, m.order[0])
			m.order = m.order[1:]
		}
	}
	m.mu.Unlock()
	return refs, nil
}

func (m *Media) Committed(id string, role api.Role) {
	m.mu.Lock()
	defer m.mu.Unlock()
	key := speakerTurn{id, role}
	if t := m.turns[key]; t != nil {
		m.pendingBytes -= len(t.pcm)
		delete(m.turns, key)
	}
}

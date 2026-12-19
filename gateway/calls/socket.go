package calls

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/coder/websocket"
	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/internalrpc"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/realtime"
)

const (
	maxAudioBytes  = 48000 // One second of 24 kHz mono, signed little-endian PCM16.
	maxImageBytes  = 1 << 20
	maxSignalBytes = ((maxImageBytes+2)/3)*4 + 2048
)

func NewSocket(conn *websocket.Conn, mode providers.CallMode, managed, binaryAudio bool) *Socket {
	conn.SetReadLimit(maxSignalBytes)
	return &Socket{conn: conn, mode: mode, managed: managed, binaryAudio: binaryAudio}
}

type InboundFrame struct {
	Type         providers.MediaKind `json:"type"`
	Data         []byte              `json:"data,omitempty"`
	MIME         string              `json:"mime,omitempty"`
	SampleRateHz int                 `json:"sample_rate_hz,omitempty"`
	Channels     int                 `json:"channels,omitempty"`
}

func parseCallFrame(raw []byte, mode providers.CallMode) (providers.RealtimeEvent, error) {
	var f InboundFrame
	if len(raw) > maxSignalBytes || !utf8.Valid(raw) || internalrpc.DecodeStrict(bytes.NewReader(raw), &f) != nil {
		return providers.RealtimeEvent{}, api.ErrInvalid
	}
	return callMediaEvent(f, mode)
}

func callMediaEvent(f InboundFrame, mode providers.CallMode) (providers.RealtimeEvent, error) {
	var format providers.MediaFormat
	switch f.Type {
	case providers.AudioChunk:
		if len(f.Data) == 0 || len(f.Data) > maxAudioBytes || len(f.Data)%2 != 0 ||
			(f.MIME != "" && f.MIME != "audio/pcm" && f.MIME != "audio/pcm16") ||
			(f.SampleRateHz != 0 && f.SampleRateHz != 24000) || (f.Channels != 0 && f.Channels != 1) {
			return providers.RealtimeEvent{}, api.ErrInvalid
		}
		format = providers.MediaFormat{MIME: "audio/pcm", SampleRateHz: 24000, Channels: 1}
	case providers.VideoFrame, providers.ScreenFrame:
		if mode != providers.Video || len(f.Data) == 0 || len(f.Data) > maxImageBytes || f.SampleRateHz != 0 || f.Channels != 0 {
			return providers.RealtimeEvent{}, api.ErrInvalid
		}
		image, err := realtime.InspectVisionFrame(f.Data, f.MIME)
		if err != nil {
			return providers.RealtimeEvent{}, err
		}
		format = providers.MediaFormat{MIME: image.MIME()}
	case providers.Interrupt, providers.CommitAudio:
		if len(f.Data) != 0 || f.MIME != "" || f.SampleRateHz != 0 || f.Channels != 0 {
			return providers.RealtimeEvent{}, api.ErrInvalid
		}
	default:
		return providers.RealtimeEvent{}, api.ErrForbidden
	}
	return providers.RealtimeEvent{Kind: f.Type, Data: f.Data, Format: format}, nil
}

type OutboundFrame struct {
	Type          providers.MediaKind `json:"type"`
	Data          []byte              `json:"data,omitempty"`
	MIME          string              `json:"mime,omitempty"`
	SampleRateHz  int                 `json:"sample_rate_hz,omitempty"`
	Channels      int                 `json:"channels,omitempty"`
	TurnID        string              `json:"turn_id,omitempty"`
	Role          api.Role            `json:"role,omitempty"`
	Text          string              `json:"text,omitempty"`
	Sequence      uint64              `json:"sequence,omitempty"`
	OffsetMS      int64               `json:"offset_ms,omitempty"`
	TaskSessionID string              `json:"task_session_id,omitempty"`
	Status        string              `json:"status,omitempty"`
	TTFAMs        *int64              `json:"ttfa_ms,omitempty"`
	Binary        bool                `json:"binary,omitempty"`
}

type Socket struct {
	conn                 *websocket.Conn
	mode                 providers.CallMode
	managed, binaryAudio bool
	writeMu              sync.Mutex
	closeOnce            sync.Once
	closeErr             error
}

func (p *Socket) Receive(ctx context.Context) (providers.RealtimeEvent, error) {
	kind, data, err := p.conn.Read(ctx)
	if err != nil {
		switch websocket.CloseStatus(err) {
		case websocket.StatusNormalClosure, websocket.StatusGoingAway:
			return providers.RealtimeEvent{}, io.EOF
		default:
			return providers.RealtimeEvent{}, err
		}
	}
	var event providers.RealtimeEvent
	if kind == websocket.MessageText && !p.managed {
		event, err = parseCallFrame(data, p.mode)
	} else if p.managed {
		event, err = p.receiveManaged(ctx, kind, data)
	} else {
		err = api.ErrInvalid
	}
	if err != nil {
		_ = p.CloseWithError(err)
	}
	return event, err
}

func (p *Socket) receiveManaged(ctx context.Context, kind websocket.MessageType, data []byte) (providers.RealtimeEvent, error) {
	if kind == websocket.MessageBinary {
		return callMediaEvent(InboundFrame{Type: providers.AudioChunk, Data: data}, p.mode)
	}
	var header struct {
		Type string `json:"type"`
	}
	if !utf8.Valid(data) || json.Unmarshal(data, &header) != nil {
		return providers.RealtimeEvent{}, api.ErrInvalid
	}
	switch header.Type {
	case "client.set_mode":
		var control struct {
			Type string
			Mode providers.CallMode
		}
		if internalrpc.DecodeStrict(bytes.NewReader(data), &control) != nil || (control.Mode != providers.Video && control.Mode != providers.Voice) {
			return providers.RealtimeEvent{}, api.ErrInvalid
		}
		p.mode = control.Mode
		return providers.RealtimeEvent{Kind: providers.SetMode, Mode: control.Mode}, nil
	case "client.barge_in", "client.playback":
		var control struct {
			Type   string
			Turn   string `json:"turn_id"`
			Played *int64 `json:"played_audio_ms"`
		}
		if internalrpc.DecodeStrict(bytes.NewReader(data), &control) != nil || control.Played == nil || *control.Played < 0 || *control.Played > realtime.MaxCallDuration.Milliseconds() || (control.Turn == "" && header.Type == "client.playback") || len(control.Turn) > 256 || strings.ContainsRune(control.Turn, 0) {
			return providers.RealtimeEvent{}, api.ErrInvalid
		}
		event := providers.RealtimeEvent{Kind: providers.Interrupt, TurnID: control.Turn, Offset: time.Duration(*control.Played) * time.Millisecond}
		if header.Type == "client.playback" {
			event.Kind = providers.PlaybackAck
		}
		return event, nil
	case "client.binary":
		// An explicit header distinguishes JPEG bytes from perfectly valid
		// PCM samples with the same leading bytes. It applies to one frame.
		var control struct {
			Type string
			Kind providers.MediaKind
			MIME string
		}
		if internalrpc.DecodeStrict(bytes.NewReader(data), &control) != nil || p.mode != providers.Video || (control.Kind != providers.VideoFrame && control.Kind != providers.ScreenFrame) || control.MIME != "image/jpeg" {
			return providers.RealtimeEvent{}, api.ErrInvalid
		}
		read, stop := context.WithTimeout(ctx, 5*time.Second)
		defer stop()
		kind, payload, err := p.conn.Read(read)
		if err != nil {
			return providers.RealtimeEvent{}, err
		}
		if kind != websocket.MessageBinary {
			return providers.RealtimeEvent{}, api.ErrInvalid
		}
		return callMediaEvent(InboundFrame{Type: control.Kind, Data: payload, MIME: control.MIME}, p.mode)
	default:
		return parseCallFrame(data, p.mode)
	}
}

func (p *Socket) Send(ctx context.Context, event providers.RealtimeEvent) error {
	frame, err := callFrame(event, p.managed)
	if err != nil || frame.Type == "" {
		return err
	}
	if p.binaryAudio && event.Kind == providers.AudioChunk {
		frame.Binary = true
		frame.Data = nil
	}
	raw, err := json.Marshal(frame)
	if err != nil {
		return err
	}
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	write, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	if err := p.conn.Write(write, websocket.MessageText, raw); err != nil {
		return err
	}
	if frame.Binary {
		return p.conn.Write(write, websocket.MessageBinary, event.Data)
	}
	return nil
}

func callFrame(event providers.RealtimeEvent, managed bool) (OutboundFrame, error) {
	// Internal tool arguments, tool results and provider credentials have no wire representation.
	switch event.Kind {
	case providers.AudioChunk, providers.TranscriptDelta, providers.TranscriptFinal, providers.SpeechStart, providers.SpeechEnd, providers.Interrupt, providers.CommitAudio:
	case providers.QuotaExhausted:
	case providers.AudioClear, providers.AudioDone, providers.TaskStatus:
		if !managed {
			return OutboundFrame{}, nil
		}
	default:
		return OutboundFrame{}, api.ErrInvalid
	}
	return OutboundFrame{
		Type: event.Kind, Data: event.Data, MIME: event.Format.MIME, SampleRateHz: event.Format.SampleRateHz,
		Channels: event.Format.Channels, TurnID: event.TurnID, Role: event.Role, Text: event.Text,
		Sequence: event.Sequence, OffsetMS: event.Offset.Milliseconds(), TaskSessionID: event.TaskSessionID, Status: event.TaskStatus, TTFAMs: event.TTFAMilliseconds(),
	}, nil
}

func (p *Socket) Close() error {
	return p.CloseWithError(nil)
}

func (p *Socket) CloseWithError(err error) error {
	p.closeOnce.Do(func() {
		code, reason := websocket.StatusNormalClosure, "call ended"
		switch {
		case errors.Is(err, api.ErrQuotaExceeded):
			code, reason = websocket.StatusPolicyViolation, fault.Classify(err).Error()
		case errors.Is(err, api.ErrForbidden), errors.Is(err, api.ErrInvalid):
			code, reason = websocket.StatusPolicyViolation, "invalid call event"
		case err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, io.EOF):
			code, reason = websocket.StatusInternalError, "call interrupted"
		}
		p.closeErr = p.conn.Close(code, reason)
	})
	return p.closeErr
}

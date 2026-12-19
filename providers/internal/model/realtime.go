package model

import (
	"context"
	"encoding/json"
	"io"
	"time"

	"github.com/lamp-agent/lampos/api"
)

type CallMode string

const (
	Voice CallMode = "VOICE_ONLY"
	Video CallMode = "VIDEO_CALL"
)

type MediaFormat struct {
	MIME                   string
	SampleRateHz, Channels int
}

type VADConfig struct {
	Threshold                          float64
	PrefixPaddingMS, SilenceDurationMS int
	// Composed STS defaults both options to true. Native adapters use their
	// own provider-side turn detection.
	AdaptiveNoiseFloor *bool `json:"adaptive_noise_floor,omitempty"`
	SemanticEOU        *bool `json:"semantic_eou,omitempty"`
	// SmartBackchannel distinguishes brief listener acknowledgements (e.g., "嗯", "uh-huh")
	// from true barge-in interruptions while the assistant is speaking.
	SmartBackchannel *bool `json:"smart_backchannel,omitempty"`
}

type RealtimeOptions struct {
	Mode                CallMode
	Instructions, Voice string
	VAD                 *VADConfig
	// OnSpeculativeTranscript receives an optional non-blocking partial transcript
	// during a semantic hesitation hold so hosts can pre-warm read-only context.
	OnSpeculativeTranscript func(context.Context, string) `json:"-"`
	// PlaybackACK is negotiated by the call coordinator for clients that
	// report played duration separately from upstream generation.
	PlaybackACK       bool
	RequireTurnAck    bool
	Context           []Message
	AudioIn, AudioOut MediaFormat
	ServerVAD         bool
	// TranscriptionModel selects the independent input transcription model. Empty uses whisper-1.
	TranscriptionModel string
	Tools              []ToolDefinition
	Budget             RealtimeBudget
}

// RealtimeBudget gates one native model response at a time. The provider must
// call Begin before dispatch and Settle once with the response usage receipt.
type RealtimeBudget interface {
	Begin() (maxOutput int64, err error)
	Settle(context.Context, Usage) error
}

type MediaKind string

const (
	AudioChunk       MediaKind = "audio.chunk"
	VideoFrame       MediaKind = "video.frame"
	ScreenFrame      MediaKind = "screen.frame"
	SpeechStart      MediaKind = "vad.speech_start"
	SpeechEnd        MediaKind = "vad.speech_end"
	Interrupt        MediaKind = "response.interrupt"
	TranscriptDelta  MediaKind = "transcript.delta"
	TranscriptFinal  MediaKind = "transcript.final"
	ToolCallReady    MediaKind = "tool.call.ready"
	ToolBatchReady   MediaKind = "tool.batch.ready"
	ToolResultSubmit MediaKind = "tool.result.submit"
	UpdateTools      MediaKind = "session.update_tools"
	CommitAudio      MediaKind = "audio.commit"
	SetMode          MediaKind = "session.set_mode"
	Announce         MediaKind = "session.announce"
	AudioDone        MediaKind = "audio.done"
	AudioClear       MediaKind = "server.audio.clear"
	PlaybackAck      MediaKind = "audio.playback_ack"
	TaskStatus       MediaKind = "call.task"
	QuotaExhausted   MediaKind = "quota.exhausted"
	// UserTurnDiscarded releases the capture for an utterance without words.
	// It is internal to the provider and call coordinator.
	UserTurnDiscarded MediaKind = "input.turn.discarded"
)

type ToolResult struct {
	CallID  string
	Output  json.RawMessage
	IsError bool
	// ProjectedText identifies a JSON string supplied by the harness. Decode
	// it once to preserve literal data boundaries on the model wire.
	ProjectedText bool `json:"-"`
}

func (r ToolResult) ModelOutput() string {
	if r.ProjectedText {
		var text string
		if json.Unmarshal(r.Output, &text) != nil {
			return "[tool output unavailable]"
		}
		return text
	}
	return string(r.Output)
}

type RealtimeEvent struct {
	// VerbatimSpeech is for direct speech synthesis of an announcement.
	// Model-backed announcements use Text with its data boundaries intact.
	VerbatimSpeech string `json:"-"`
	// CancelOnly on Interrupt stops generation immediately. A subsequent
	// Interrupt for the same item carries the final played offset from the client.
	CancelOnly bool
	// SentenceStart marks a transcript segment timed to the first audio
	// sample of a synthesized sentence. Offset is relative to the item.
	SentenceStart bool
	Kind          MediaKind
	TurnID        string
	// TurnID identifies the conversation item; ResponseID identifies the
	// generation containing that item. ContentIndex selects an audio part.
	ResponseID   string
	ContentIndex int
	Mode         CallMode
	// TTFA is present when first audio was observed. A measured duration can
	// be zero on clocks whose resolution exceeds the response latency.
	TTFA                      *time.Duration
	TaskSessionID, TaskStatus string
	Role                      api.Role
	Sequence                  uint64
	Offset                    time.Duration
	Data                      []byte
	Text                      string
	Format                    MediaFormat
	ToolCall                  *ToolCall
	ToolCalls                 []ToolCall
	ToolResult                *ToolResult
	Tools                     []ToolDefinition
}

func (e RealtimeEvent) TTFAMilliseconds() *int64 {
	if e.TTFA == nil {
		return nil
	}
	ms := e.TTFA.Milliseconds()
	return &ms
}

// Implementations support one sender and one receiver concurrently. Close unblocks both.
type RealtimeSession interface {
	Send(context.Context, RealtimeEvent) error
	Receive(context.Context) (RealtimeEvent, error)
	io.Closer
}

// SeedIndex is the one-based message index in RealtimeOptions.Context. Zero
// denotes a tool output sent during the live conversation.
type ToolOutputEdit struct {
	SeedIndex    int
	CallID, Text string
}

type RealtimeHistoryEditor interface {
	ReplaceToolOutputs(context.Context, []ToolOutputEdit) error
}

// RealtimeTurnAcknowledger lets a composed model wait for the coordinator to
// finish refreshing the active tool and context projection before inference.
type RealtimeTurnAcknowledger interface {
	AcknowledgeUserTurn(context.Context, string) error
}

type RealtimeProvider interface {
	Open(context.Context, RealtimeOptions) (RealtimeSession, error)
}

type RealtimeBudgetProvider interface {
	SupportsRealtimeBudget() bool
}

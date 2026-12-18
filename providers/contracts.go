// Package providers owns the application's model contracts and role routing.
package providers

import (
	"context"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/providers/internal/model"
)

type Part = model.Part
type Message = model.Message
type ToolDefinition = model.ToolDefinition
type ToolCall = model.ToolCall
type ToolChoice = model.ToolChoice
type Usage = model.Usage
type ChatRequest = model.ChatRequest
type ChatResult = model.ChatResult
type ToolDelta = model.ToolDelta
type ChatDelta = model.ChatDelta
type Continuation = model.Continuation

const MaxContinuationBytes = model.MaxContinuationBytes

// ParseContinuation restores a private tool-turn receipt after the caller has
// authenticated and decrypted it within the original run.
func ParseContinuation(data []byte) (*Continuation, error) {
	return model.ParseContinuation(data)
}

// CanonicalTools returns the same ordered definitions for inference and replay.
func CanonicalTools(tools []ToolDefinition) ([]ToolDefinition, error) {
	return model.CanonicalTools(tools)
}

// EstimateTextTokens budgets text before a provider returns measured usage.
func EstimateTextTokens(text string) int {
	return (utf8.RuneCountInString(text) + 1) / 2
}

type ChatProvider interface {
	Complete(context.Context, ChatRequest) (ChatResult, error)
	Stream(context.Context, ChatRequest, func(ChatDelta) error) error
}

type EmbeddingProvider interface {
	Embed(context.Context, []string) ([][]float32, Usage, error)
}

type RerankProvider interface {
	Rerank(ctx context.Context, query string, documents []string) ([]float64, Usage, error)
}

type CallMode = model.CallMode
type MediaFormat = model.MediaFormat
type VADConfig = model.VADConfig
type RealtimeOptions = model.RealtimeOptions
type MediaKind = model.MediaKind
type ToolResult = model.ToolResult
type RealtimeEvent = model.RealtimeEvent
type RealtimeSession = model.RealtimeSession
type ToolOutputEdit = model.ToolOutputEdit
type RealtimeHistoryEditor = model.RealtimeHistoryEditor
type RealtimeTurnAcknowledger = model.RealtimeTurnAcknowledger
type RealtimeProvider = model.RealtimeProvider
type RealtimeBudgetProvider = model.RealtimeBudgetProvider

const (
	Voice             = model.Voice
	Video             = model.Video
	AudioChunk        = model.AudioChunk
	VideoFrame        = model.VideoFrame
	ScreenFrame       = model.ScreenFrame
	SpeechStart       = model.SpeechStart
	SpeechEnd         = model.SpeechEnd
	Interrupt         = model.Interrupt
	TranscriptDelta   = model.TranscriptDelta
	TranscriptFinal   = model.TranscriptFinal
	ToolCallReady     = model.ToolCallReady
	ToolBatchReady    = model.ToolBatchReady
	ToolResultSubmit  = model.ToolResultSubmit
	UpdateTools       = model.UpdateTools
	CommitAudio       = model.CommitAudio
	SetMode           = model.SetMode
	Announce          = model.Announce
	AudioDone         = model.AudioDone
	AudioClear        = model.AudioClear
	PlaybackAck       = model.PlaybackAck
	TaskStatus        = model.TaskStatus
	QuotaExhausted    = model.QuotaExhausted
	UserTurnDiscarded = model.UserTurnDiscarded
)

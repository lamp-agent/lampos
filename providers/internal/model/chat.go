// Package model holds the shared types of the public provider contracts and their adapters.
package model

import (
	"encoding/json"
	"errors"
	"math"
	"sync/atomic"

	"github.com/lamp-agent/lampos/api"
)

type Part struct {
	Text, ImageURL string
}

type Message struct {
	Role       api.Role
	Parts      []Part
	ToolCallID string
	ToolCalls  []ToolCall
	// Continuation belongs only to this assistant tool batch. The runtime
	// reattaches it after projection from a private, encrypted checkpoint.
	Continuation *Continuation `json:"-"`
	// ContinuesTurn marks a user instruction inside an existing turn for context budgeting.
	// Provider adapters transmit its ordinary user role and content.
	ContinuesTurn bool `json:",omitempty"`
	// CacheBreakpoint identifies a trusted stable prefix or a committed rolling summary.
	CacheBreakpoint bool `json:"-"`
	// UntrustedSource is assigned by the server before projection. It is never
	// accepted from a model or emitted on the provider wire.
	UntrustedSource string         `json:"-"`
	TrustLevel      api.TrustLevel `json:"-"`
	// ProjectionTag links one private runtime observation across context
	// trimming. It is cleared at the model boundary and never serialized.
	ProjectionTag uint32 `json:"-"`
}

func (m Message) StartsUserTurn() bool { return m.Role == api.User && !m.ContinuesTurn }

type ToolDefinition struct {
	Name, Description string
	Parameters        json.RawMessage
	// Registry-owned execution metadata is never part of a model schema,
	// static provider prefix or replay cassette.
	UntrustedOutput bool `json:"-"`
	RemoteHTTP      bool `json:"-"`
}

type ToolChoice struct {
	// Mode is auto, none, required, or function. Name selects the function in function mode.
	Mode string
	Name string
}

type ToolCall struct {
	ID, Name, Arguments string
}

type Usage struct {
	InputTokens, OutputTokens, TotalTokens int64
	CachedPromptTokens                     int64 `json:"cached_prompt_tokens,omitempty"`
	// ReportedZeroCacheHits distinguishes an explicitly measured zero from an absent cache receipt.
	ReportedZeroCacheHits bool `json:"zero_cache_usage_reported,omitempty"`
	// Pricing is host-owned metadata and cannot be read from a wire receipt.
	pricing TokenPricing
	priced  bool
}

// ValidateAfter verifies a cumulative usage snapshot for one model request.
// Some endpoints omit total_tokens. Cache hits are a subset of prompt tokens.
func (u Usage) ValidateAfter(previous Usage) error {
	if u.InputTokens < previous.InputTokens || u.OutputTokens < previous.OutputTokens ||
		u.CachedPromptTokens < previous.CachedPromptTokens || u.TotalTokens < 0 {
		return errors.New("model returned negative or decreasing token usage")
	}
	if u.CachedPromptTokens > u.InputTokens || u.InputTokens > math.MaxInt64-u.OutputTokens ||
		(u.TotalTokens != 0 && u.TotalTokens != u.InputTokens+u.OutputTokens) {
		return errors.New("model returned inconsistent token usage")
	}
	return nil
}

type ChatRequest struct {
	Messages   []Message
	Tools      []ToolDefinition
	Model      string // An empty value uses the routed endpoint's default model.
	ToolChoice *ToolChoice
	// MaxCompletionTokens is the output bound reserved for this request. Zero uses the endpoint default.
	MaxCompletionTokens int64
	// Bound inside a single native transport attempt, never at the router.
	continuationKey [32]byte
	// Attempt-local, shared by value copies made during wire encoding.
	replayedBatches *atomic.Int64
}

type ChatResult struct {
	Message      Message
	Usage        Usage
	FinishReason string
}

type ToolDelta struct {
	Index int
	ToolCall
}

type ChatDelta struct {
	Text, FinishReason string
	// PublicSummary is an optional provider-authored summary intended for the user.
	PublicSummary string
	Tools         []ToolDelta
	Usage         *Usage
	// ReadyTools is a transient hint for authorized read-only prefetches.
	// A later delta may change the call or abort the turn. Never use a hint
	// for committed dispatch or persist it for replay.
	ReadyTools []ToolDelta `json:"-"`
	// ToolCalls contains complete calls in index order when the choice finishes with tool_calls.
	// The consumer may dispatch them after Stream returns successfully.
	ToolCalls []ToolCall
	// Present only alongside a completed ToolCalls batch. Like ToolCalls,
	// this is unusable until the streaming request succeeds.
	Continuation *Continuation `json:"-"`
}

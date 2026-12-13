package model

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"sync/atomic"

	"github.com/lamp-agent/lampos/api"
)

const (
	MaxContinuationBytes = 256 << 10
	continuationVersion  = 1
	continuationHeader   = 1 + sha256.Size
)

// Continuation is immutable. The version and binding tag are followed by a
// provider-specific, typed replay recipe. This is NOT encryption. Only the
// owning runtime may persist it, after sealing it against the run identity.
type Continuation struct{ wire string }

// Size includes the binding and recipe metadata so metering can bound the
// replay contribution without decoding or copying opaque provider data.
func (c *Continuation) Size() int {
	if c == nil {
		return 0
	}
	return len(c.wire)
}

func (Continuation) String() string     { return "[private provider continuation]" }
func (c Continuation) GoString() string { return c.String() }

// TrackReplay returns a fresh counter for a single observed transport attempt.
// A timed-out attempt may finish late. Its writes never reach another attempt.
// Keep these functions internal so plugin clients cannot supply the metric.
func TrackReplay(q ChatRequest, enabled bool) ChatRequest {
	q.replayedBatches = nil
	if enabled {
		q.replayedBatches = new(atomic.Int64)
	}
	return q
}

// RecordReplay counts a whole assistant batch after adapter-specific layout
// checks. A valid binding alone does not guarantee a usable wire recipe.
func RecordReplay(q ChatRequest) {
	if q.replayedBatches != nil {
		q.replayedBatches.Add(1)
	}
}

func ReplayedBatches(q ChatRequest) int {
	if q.replayedBatches == nil {
		return 0
	}
	return int(q.replayedBatches.Load())
}

var errContinuation = errors.New("invalid private provider continuation")

func (c *Continuation) MarshalBinary() ([]byte, error) {
	if c == nil || len(c.wire) <= continuationHeader {
		return nil, errContinuation
	}
	return []byte(c.wire), nil
}

func ParseContinuation(raw []byte) (*Continuation, error) {
	if len(raw) <= continuationHeader || len(raw) > MaxContinuationBytes ||
		raw[0] != continuationVersion || !json.Valid(raw[continuationHeader:]) {
		return nil, errContinuation
	}
	return &Continuation{wire: string(raw)}, nil
}

// BindTurn pins the request credential exactly once. A rotation during an
// attempt cannot cause state validated for A to be sent using B's credential.
// Both q and the client holding the returned lookup must be per-attempt copies.
func (e Endpoint) BindTurn(ctx context.Context, q *ChatRequest, lookup func(string) string) (func(string) string, error) {
	if err := RequireLiveEndpoint(ctx); err != nil {
		return nil, err
	}
	var key string
	if e.APIKeyEnv != "" {
		key = lookup(e.APIKeyEnv)
	}
	id := q.Model
	if id == "" {
		id = e.Model
	}
	mac := hmac.New(sha256.New, []byte(key))
	_ = json.NewEncoder(mac).Encode([]any{"lamp.provider.continuation.v1", e.Protocol, e.BaseURL, e.APIKeyEnv, id,
		e.AdaptiveThinking, e.ThinkingBudgetTokens, e.ExposeReasoningSummary})
	// Preserve existing bindings for deployments without an explicit effort.
	if e.ReasoningEffort != "" {
		_ = json.NewEncoder(mac).Encode(e.ReasoningEffort)
	}
	copy(q.continuationKey[:], mac.Sum(nil))
	return func(name string) string {
		if name == e.APIKeyEnv {
			return key
		}
		return ""
	}, nil
}

func (q ChatRequest) continuationTag(text string, calls []ToolCall, payload []byte) []byte {
	mac := hmac.New(sha256.New, q.continuationKey[:])
	_ = json.NewEncoder(mac).Encode(calls)
	digest := sha256.New()
	_, _ = io.WriteString(digest, text)
	mac.Write(digest.Sum(nil))
	mac.Write(payload)
	return mac.Sum(nil)
}

// CaptureContinuation retains only successful tool rounds. Extra-large
// receipts degrade to public history rather than discarding valid tool work.
func (q ChatRequest) CaptureContinuation(text string, calls []ToolCall, recipe any) *Continuation {
	if len(calls) == 0 || q.continuationKey == [32]byte{} {
		return nil
	}
	payload, err := json.Marshal(recipe)
	if err != nil || len(payload)+continuationHeader > MaxContinuationBytes {
		return nil
	}
	raw := make([]byte, 1, continuationHeader+len(payload))
	raw[0] = continuationVersion
	raw = append(raw, q.continuationTag(text, calls, payload)...)
	return &Continuation{wire: string(append(raw, payload...))}
}

// RestoreContinuation verifies the attempted endpoint and exact projected
// assistant text and ordered tool batch before decoding any provider fields.
func (q ChatRequest) RestoreContinuation(m Message, recipe any) (string, bool) {
	if m.Continuation == nil || m.Role != api.Assistant || len(m.ToolCalls) == 0 || q.continuationKey == [32]byte{} {
		return "", false
	}
	raw, err := m.Continuation.MarshalBinary()
	if err != nil {
		return "", false
	}
	var text strings.Builder
	for _, p := range m.Parts {
		if p.ImageURL != "" {
			return "", false
		}
		text.WriteString(p.Text)
	}
	payload := raw[continuationHeader:]
	tag := q.continuationTag(text.String(), m.ToolCalls, payload)
	if !hmac.Equal(tag, raw[1:continuationHeader]) || json.Unmarshal(payload, recipe) != nil {
		return "", false
	}
	return text.String(), true
}

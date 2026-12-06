package realtime

import (
	"context"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers"
)

// SpeechWarmup observes provider-side VAD metadata. Its callback receives
// neither audio nor transcripts, and its lifetime is bounded by the call.
// The return value reports admission, not eventual completion.
type SpeechWarmup func(kind providers.MediaKind, role api.Role, turnID string) bool

// NewSpeechWarmup admits at most one outstanding hint per call. An unavailable
// prewarm service must never pause media delivery, playback or interruption.
func NewSpeechWarmup(ctx context.Context, warm func(context.Context)) SpeechWarmup {
	var mu sync.Mutex
	var busy bool
	var last string
	var sent time.Time
	return func(kind providers.MediaKind, role api.Role, turnID string) bool {
		if kind != providers.SpeechStart || turnID == "" || role != "" && role != api.User || warm == nil || ctx.Err() != nil {
			return false
		}
		mu.Lock()
		if busy || last == turnID || time.Since(sent) < 350*time.Millisecond {
			mu.Unlock()
			return false
		}
		last, sent, busy = turnID, time.Now(), true
		mu.Unlock()
		go func() {
			defer func() {
				mu.Lock()
				busy = false
				mu.Unlock()
			}()
			hint, cancel := context.WithTimeout(ctx, 2*time.Second)
			defer cancel()
			if hint.Err() == nil {
				warm(hint)
			}
		}()
		return true
	}
}

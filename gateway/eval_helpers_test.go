package gateway

import (
	"context"
	"time"

	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

// Withhold background claims. Every admission, checkpoint and lease transition
// still belongs to the real durable store and each worker advances a fenced run.
type evalWorkQueue struct{ store.RunStore }

func (evalWorkQueue) ClaimRun(context.Context, string, time.Duration) (*store.Run, error) {
	return nil, nil
}

type evalModelScript struct {
	providers.Loopback
	stream func(context.Context, providers.ChatRequest, func(providers.ChatDelta) error) error
}

func (m evalModelScript) Stream(ctx context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	return m.stream(ctx, r, emit)
}
func evalSay(emit func(providers.ChatDelta) error, s string) error {
	return emit(providers.ChatDelta{Text: s, FinishReason: "stop"})
}

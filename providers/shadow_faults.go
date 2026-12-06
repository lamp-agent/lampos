package providers

import (
	"context"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/resilience/chaos"
)

// ShadowModelFaults wraps the primary cassette in a drill's private registry.
// Fixed fragments exercise the provider contract without exposing user content.
func ShadowModelFaults(cassette ChatProvider) ChatProvider {
	return shadowModel{cassette}
}

type shadowModel struct{ cassette ChatProvider }

func (s shadowModel) Complete(ctx context.Context, q ChatRequest) (ChatResult, error) {
	if hit, err := chaos.ModelFailure(ctx, nil); hit {
		return ChatResult{}, err
	}
	if s.cassette == nil {
		return ChatResult{}, api.ErrUnavailable
	}
	return s.cassette.Complete(ctx, q)
}

func (s shadowModel) Stream(ctx context.Context, q ChatRequest, emit func(ChatDelta) error) error {
	if emit == nil {
		return api.ErrInvalid
	}
	hit, err := chaos.ModelFailure(ctx, func(point chaos.Point) error {
		if point == chaos.StreamDrop {
			return emit(ChatDelta{Tools: []ToolDelta{{Index: 0, ToolCall: ToolCall{
				ID: "drill-partial", Name: "drill_fixture_read", Arguments: "{",
			}}}})
		}
		return emit(ChatDelta{Text: "drill fixture"})
	})
	if hit {
		return err
	}
	if s.cassette == nil {
		return api.ErrUnavailable
	}
	return s.cassette.Stream(ctx, q, emit)
}

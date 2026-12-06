package openai

import (
	"context"
	"errors"
	"sync"

	"github.com/coder/websocket/wsjson"
	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers/internal/model"
)

// This marker stays in the native adapter's receive queue and is never sent to
// the call coordinator. It settles usage before any tool continuation starts.
const responseUsageReceipt model.MediaKind = "response.usage.receipt"

type nativeRealtimeBudget struct {
	ledger                                model.RealtimeBudget
	mu                                    sync.Mutex
	active, awaitingTools, pending, ended bool
	responseID                            string
	// The receiver owns the receipt until it reaches the front of its queue.
	usage  *realtimeUsage
	failed bool
}

type realtimeUsage struct {
	Input   int64 `json:"input_tokens"`
	Output  int64 `json:"output_tokens"`
	Total   int64 `json:"total_tokens"`
	Details struct {
		Cached int64 `json:"cached_tokens"`
	} `json:"input_token_details"`
}

func (u *realtimeUsage) tokens() model.Usage {
	return model.Usage{InputTokens: u.Input, OutputTokens: u.Output, TotalTokens: u.Total, CachedPromptTokens: u.Details.Cached}
}

func (*RealtimeClient) SupportsRealtimeBudget() bool { return true }

func (s *realtimeSession) AcknowledgeUserTurn(ctx context.Context, _ string) error {
	if s.budget == nil {
		return ctx.Err()
	}
	return s.createResponse(ctx, nil, true)
}

func (s *realtimeSession) createResponse(ctx context.Context, settings object, queue bool) error {
	if b := s.budget; b != nil {
		b.mu.Lock()
		defer b.mu.Unlock()
		if b.ended {
			return nil
		}
		if b.active || b.awaitingTools && (queue || settings != nil) {
			if queue {
				b.pending = true
				return nil
			}
			return api.ErrConflict
		}
		return s.startBudgetedResponse(ctx, settings)
	}
	wire := object{"type": "response.create"}
	if settings != nil {
		wire["response"] = settings
	}
	return wsjson.Write(ctx, s.conn, wire)
}

// Called with budget.mu held. Keep the hold if the send's outcome is unknown.
func (s *realtimeSession) startBudgetedResponse(ctx context.Context, settings object) error {
	b := s.budget
	cap, err := b.ledger.Begin()
	if err != nil {
		return err
	}
	b.active, b.awaitingTools, b.pending = true, false, false
	if settings == nil {
		settings = object{}
	}
	settings["max_output_tokens"] = cap
	return wsjson.Write(ctx, s.conn, object{"type": "response.create", "response": settings})
}

func (b *nativeRealtimeBudget) observeResponse(id string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.active || (b.responseID != "" && b.responseID != id) {
		return errors.New("unreserved realtime response")
	}
	b.responseID = id
	return nil
}

func (s *realtimeSession) reconcileResponse(ctx context.Context) (bool, error) {
	b := s.budget
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.active || b.usage == nil {
		return false, errors.New("missing realtime response usage")
	}
	err := b.ledger.Settle(ctx, b.usage.tokens())
	b.active, b.responseID, b.usage = false, "", nil
	if errors.Is(err, api.ErrQuotaExceeded) {
		b.ended, b.pending = true, false
		return true, nil
	}
	if err != nil {
		return false, err
	}
	if b.failed {
		return false, errors.New("realtime response did not complete")
	}
	// A tool batch must first submit its results, which start the next response.
	b.awaitingTools = len(s.ready) != 0
	if b.pending && !b.awaitingTools {
		return false, s.startBudgetedResponse(ctx, nil)
	}
	return false, nil
}

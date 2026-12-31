package engine

import (
	"context"

	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/pkg/boundary"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
	"go.opentelemetry.io/otel/trace"
)

func (p *HarnessProfile) configureRouting(router *providers.Router, tier providers.ModelTier) {
	p.routingEnabled = p.routingEnabled && p.ModelRole == providers.DotChat && p.Model == "" &&
		(p.AgentCeiling == nil || p.AgentCeiling.ModelRole == "") && router.Enabled(tier)
	p.modelTier = tier
}

func routeContext(ctx context.Context, s harness.Session) (context.Context, error) {
	c, err := toolCompartment(ctx, s)
	if err != nil {
		return ctx, err
	}
	return traffic.WithContext(ctx, c)
}

func (h *DynamicHarness) selectModelRoute(ctx context.Context, p HarnessProfile, req providers.ChatRequest, pinned providers.RoutingDecision, failures boundary.ToolFailureStreak) (providers.RoutingDecision, error) {
	q := providers.RoutingInput{
		Override: p.modelTier, Pinned: pinned, Defcon: int(defcon.Current()),
		ToolFailures: max(failures.Consecutive, failures.Count),
	}
	if q.SampleBudget() {
		q.BudgetPressure = routeBudgetPressure(ctx)
	}
	if err := ctx.Err(); err != nil {
		return providers.RoutingDecision{}, err
	}
	return h.cfg.ModelRouter.SelectContext(ctx, req, q)
}

func routeBudgetPressure(ctx context.Context) bool {
	m := meter(ctx)
	if m == nil || m.ledger == nil || !m.limits.TokenLimited() {
		return false
	}
	// Probe the same owner-scoped balances as admission, using the usage
	// threshold that leaves 20% of each configured run or daily limit.
	// The read creates no charge. Reserve still enforces the actual limits.
	threshold := func(limit int64) int64 {
		return (limit*(100-providers.BudgetPressurePercent) + 99) / 100
	}
	l := m.limits
	l.AppDailyTokens = threshold(l.AppDailyTokens)
	l.AgentDailyTokens = threshold(l.AgentDailyTokens)
	l.UserDailyTokens = threshold(l.UserDailyTokens)
	l.MaxRunTokens = threshold(l.MaxRunTokens)
	l.MaxRunSteps, l.MaxRunToolCalls = 0, 0
	// Treat unavailable budget data as pressure. Admission still decides if
	// the selected model can run.
	return m.ledger.Check(ctx, m.scope, l) != nil
}

func (h *DynamicHarness) routedModel(ctx context.Context, decision providers.RoutingDecision) (context.Context, providers.ChatProvider, error) {
	if telemetry.Enabled() {
		telemetry.SetModelRoute(trace.SpanFromContext(ctx), string(decision.Tier), decision.Reason)
	}
	ctx = h.cfg.ModelRouter.Monitor(ctx, decision)
	model, err := h.cfg.Chat(ctx, decision.Tier.Role())
	if err == nil && model == nil {
		err = providers.ErrUnavailable
	}
	return ctx, model, err
}

package providers

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/lamp-agent/lampos/api"
)

// ModelTier selects a logical chat route. Auto delegates selection to the router.
type ModelTier string

const (
	TierAuto     ModelTier = "auto"
	TierEconomy  ModelTier = "economy"
	TierStandard ModelTier = "standard"
	TierFrontier ModelTier = "frontier"

	// BudgetPressurePercent is the maximum remaining run or daily allowance
	// at which automatic routing prefers the economy tier.
	BudgetPressurePercent = 20
)

func (t ModelTier) Valid() bool { return t == TierAuto || t.Role() != "" }

func (t ModelTier) Role() Role {
	switch t {
	case TierEconomy:
		return Economy
	case TierStandard:
		return DotChat
	case TierFrontier:
		return Frontier
	default:
		return ""
	}
}

// Permits reports whether a caller can narrow the blueprint's tier.
func (t ModelTier) Permits(requested ModelTier) bool {
	if t == "" || t == TierAuto {
		return requested.Valid()
	}
	return requested == t || requested == TierEconomy || t == TierFrontier && requested == TierStandard
}

type RouterConfig struct {
	Enabled bool `yaml:"enabled"`
}

const telemetryWindowSize = 32

type roleTelemetry struct {
	outcomes [telemetryWindowSize]bool // true = error
	pos      int
	count    int
	errors   int
	avgTTFT  time.Duration
}

// Router selects among configured logical roles before the provider admission
// path. Its availability predicate only checks route configuration.
type Router struct {
	config    RouterConfig
	available func(Role) bool
	mu        sync.RWMutex
	stats     map[Role]*roleTelemetry
}

func NewRouter(config RouterConfig, available func(Role) bool) *Router {
	return &Router{
		config:    config,
		available: available,
		stats:     make(map[Role]*roleTelemetry),
	}
}

// RecordOutcome updates bounded rolling latency and error telemetry for a role
// so degraded tiers can automatically fail over to healthy alternatives.
func (r *Router) RecordOutcome(role Role, ttft time.Duration, err error) {
	if r == nil || role == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stats == nil {
		r.stats = make(map[Role]*roleTelemetry)
	}
	s := r.stats[role]
	if s == nil {
		s = &roleTelemetry{}
		r.stats[role] = s
	}
	if s.count == telemetryWindowSize && s.outcomes[s.pos] {
		s.errors--
	}
	failed := err != nil
	s.outcomes[s.pos] = failed
	if failed {
		s.errors++
	}
	s.pos = (s.pos + 1) % telemetryWindowSize
	if s.count < telemetryWindowSize {
		s.count++
	}
	if ttft > 0 {
		if s.avgTTFT == 0 {
			s.avgTTFT = ttft
		} else {
			s.avgTTFT = (s.avgTTFT*3 + ttft) / 4
		}
	}
}

func (r *Router) routeDegraded(role Role) bool {
	if r == nil || role == "" {
		return false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	s := r.stats[role]
	if s == nil || s.count < 4 {
		return false
	}
	// Trigger failover when >= 50% of the recent window failed.
	return s.errors*2 >= s.count
}

func (r *Router) Enabled(blueprint ModelTier) bool {
	return r != nil && (r.config.Enabled || blueprint.Valid())
}

type RoutingDecision struct {
	Tier   ModelTier `json:"tier"`
	Reason string    `json:"reason"`
}

func (d RoutingDecision) Valid() bool {
	if d.Tier.Role() == "" {
		return false
	}
	switch d.Reason {
	case "override", "defcon", "budget", "tool_failures", "complexity", "simple", "default", "tier_unconfigured", "telemetry_failover":
		return true
	}
	return false
}

type RoutingInput struct {
	// Override is the more restrictive choice from the Agent and request.
	Override       ModelTier
	Pinned         RoutingDecision
	Defcon         int
	BudgetPressure bool
	ToolFailures   int
}

// SampleBudget avoids another ledger trip on ordinary model iterations.
func (q RoutingInput) SampleBudget() bool {
	return q.Defcon < 2 && (q.Pinned.Tier == "" || q.escalates())
}

func (q RoutingInput) escalates() bool {
	return (q.Override == "" || q.Override == TierAuto) && q.ToolFailures >= 2 &&
		q.Pinned.Tier != TierFrontier && q.Pinned.Reason != "tool_failures" && q.Pinned.Reason != "defcon"
}

// Select does not change the request or its canonical prefix. A pin survives
// context growth and registry recovery for the rest of the turn.
func (r *Router) Select(req ChatRequest, q RoutingInput) (RoutingDecision, error) {
	if q.Override != "" && !q.Override.Valid() || q.Pinned != (RoutingDecision{}) && !q.Pinned.Valid() {
		return RoutingDecision{}, fmt.Errorf("%w: invalid routing policy", api.ErrInvalid)
	}
	has := func(t ModelTier) bool { return r.available == nil || r.available(t.Role()) }
	choose := func(t ModelTier, reason string) (RoutingDecision, error) {
		if !has(t) {
			return RoutingDecision{}, fmt.Errorf("%w for %s", ErrUnavailable, t.Role())
		}
		return RoutingDecision{Tier: t, Reason: reason}, nil
	}
	if q.Defcon >= 2 {
		return choose(TierEconomy, "defcon")
	}
	if q.Pinned.Tier != "" {
		if !q.Override.Permits(q.Pinned.Tier) {
			// A resumed turn may have been pinned under an older policy.
			return choose(q.Override, "override")
		}
		if q.escalates() && !q.BudgetPressure {
			if q.Pinned.Tier == TierEconomy && has(TierStandard) {
				return choose(TierStandard, "tool_failures")
			}
			if q.Pinned.Tier == TierStandard && has(TierFrontier) {
				return choose(TierFrontier, "tool_failures")
			}
		}
		return q.Pinned, nil
	}
	if q.BudgetPressure {
		if has(TierEconomy) {
			return choose(TierEconomy, "budget")
		}
		if q.Override != TierEconomy && has(TierStandard) {
			return choose(TierStandard, "budget")
		}
	}
	if q.Override != "" && q.Override != TierAuto {
		return choose(q.Override, "override")
	}
	tier, reason := classify(req)
	if r.routeDegraded(tier.Role()) {
		for _, fallback := range []ModelTier{TierFrontier, TierStandard, TierEconomy} {
			if fallback != tier && has(fallback) && !r.routeDegraded(fallback.Role()) {
				return RoutingDecision{Tier: fallback, Reason: "telemetry_failover"}, nil
			}
		}
	}
	if !has(tier) {
		return choose(TierStandard, "tier_unconfigured")
	}
	return choose(tier, reason)
}

var zhComplexityKeywords = []string{
	"架构", "重构", "调试", "排查", "根因", "证明", "设计", "并发", "死锁", "安全审计", "性能分析", "方案对比", "分布式", "事务", "状态机",
}

func classify(req ChatRequest) (ModelTier, string) {
	var turns, tokens, attachments, priorTools int
	var latestUser Message
	for _, message := range req.Messages {
		if message.Role == api.User {
			if !message.ContinuesTurn {
				turns++
			}
			latestUser = message
		}
		for _, part := range message.Parts {
			tokens += EstimateTextTokens(part.Text)
			if part.ImageURL != "" {
				attachments++
			}
		}
		for _, call := range message.ToolCalls {
			tokens += EstimateTextTokens(call.Arguments)
			priorTools++
		}
	}
	for _, tool := range req.Tools {
		tokens += EstimateTextTokens(tool.Description) + (len(tool.Parameters)+1)/2
	}
	var inputTokens int
	signals := make(map[string]bool)
	for _, part := range latestUser.Parts {
		text := part.Text
		inputTokens += EstimateTextTokens(text)
		if strings.Contains(text, "```") {
			signals["code block"] = true
		}
		if strings.Contains(text, "panic:") || strings.Contains(text, "Traceback") || strings.Contains(text, "goroutine ") {
			signals["stack trace"] = true
		}
		if strings.Count(text, "\n\n") >= 2 {
			signals["multi_paragraph"] = true
		}
		lower := strings.ToLower(text)
		for _, kw := range zhComplexityKeywords {
			if strings.Contains(text, kw) {
				signals["zh:"+kw] = true
			}
		}
		words := strings.FieldsFunc(lower, func(r rune) bool {
			return !unicode.IsLetter(r)
		})
		for _, word := range words {
			switch word {
			case "architect", "architecture", "debug", "design", "implement", "investigate", "refactor", "plan", "analyze", "concurrency", "deadlock", "benchmark":
				signals[word] = true
			}
		}
	}
	score := len(signals)
	if signals["code block"] {
		score++
	}
	if signals["stack trace"] {
		score += 2
	}
	if attachments > 0 {
		score += 2
	}
	if turns >= 6 || tokens >= 4000 {
		score++
	}
	if priorTools >= 3 || len(req.Tools) >= 12 {
		score++
	}
	if tokens >= 12000 || score >= 3 {
		return TierFrontier, "complexity"
	}
	if len(signals) == 0 && attachments == 0 && priorTools == 0 &&
		turns <= 2 && tokens < 4000 && inputTokens <= 150 && len(req.Tools) <= 20 {
		return TierEconomy, "simple"
	}
	return TierStandard, "default"
}

type selectedRouteKey struct{}

// WithSelectedRoute carries a smart router selection alongside the request.
func WithSelectedRoute(ctx context.Context, decision RoutingDecision) context.Context {
	return context.WithValue(ctx, selectedRouteKey{}, decision.Tier.Role())
}

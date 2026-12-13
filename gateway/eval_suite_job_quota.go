package gateway

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync/atomic"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/quota"
	"github.com/lamp-agent/lampos/providers"
)

// Each creator trial has one native episode. The episode lock guards add,
// and runner.Run joins all calls before total. Price the final cumulative
// receipt of each inference separately, including any routed compaction.
type creatorTrialCost struct {
	priced, micros int64
}

func (c *creatorTrialCost) add(u providers.Usage) {
	cost, priced, err := u.CostMicros()
	if err == nil && priced && cost <= math.MaxInt64-c.micros {
		c.priced++
		c.micros += cost
	}
}

func (c creatorTrialCost) total(steps int64) *int64 {
	if steps == 0 || steps != c.priced {
		return nil
	}
	return &c.micros
}

// Isolate synthetic sessions while charging the authenticated creator. Keep
// one run budget per logical case across lease takeovers. The harness assigns
// a fresh operation to each physical inference and settles that receipt once.
type creatorTrialLedger struct {
	base         quota.Ledger
	scope        quota.Scope
	fixtureTools bool
	exhausted    atomic.Bool
}

func (s *service) trialLedger(c evalCaseClaim) *creatorTrialLedger {
	return &creatorTrialLedger{base: s.interopLedger, scope: quota.Scope{
		Tenant: c.owner.TenantID, User: c.owner.UserID, Agent: c.agent,
		Run: fmt.Sprintf("agent-eval:%s:%d", c.id, c.index), CreatedAt: c.createdAt.UTC(),
	}}
}

func (l *creatorTrialLedger) Check(ctx context.Context, _ quota.Scope, limits quota.Limits) error {
	if l.base == nil {
		return errEvalUnavailable
	}
	return l.base.Check(ctx, l.scope, limits)
}

func (l *creatorTrialLedger) Reserve(ctx context.Context, _ quota.Scope, limits quota.Limits, charge quota.Charge) (quota.Reservation, error) {
	if l.base == nil {
		return quota.Reservation{}, errEvalUnavailable
	}
	if (charge.Tool && !l.fixtureTools) || charge.Embedding {
		return quota.Reservation{}, api.ErrForbidden
	}
	res, err := l.base.Reserve(ctx, l.scope, limits, charge)
	if errors.Is(err, api.ErrQuotaExceeded) {
		l.exhausted.Store(true)
	}
	return res, err
}

func (l *creatorTrialLedger) Settle(ctx context.Context, r quota.Reservation, total int64) error {
	if l.base == nil || r.Scope != l.scope {
		return api.ErrForbidden
	}
	return l.base.Settle(ctx, r, total)
}

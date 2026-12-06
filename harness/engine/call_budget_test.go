package engine

import (
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/quota"
	"github.com/lamp-agent/lampos/providers"
)

func TestCallBudgetStepLimitAndUnusedHold(t *testing.T) {
	ctx := t.Context()
	for _, start := range []bool{false, true} {
		m := &runMeter{ledger: quota.NewMemory(), limits: quota.Limits{MaxRunSteps: 1, UserDailyTokens: 10},
			scope: quota.Scope{Tenant: "tenant", Agent: "agent", User: "owner", Run: "call", CreatedAt: time.Now()}}
		b := &callBudget{meter: m}
		if err := b.reserve(ctx); err != nil {
			t.Fatal(err)
		}
		if start {
			if limit, err := b.Begin(); err != nil || limit != 10 {
				t.Fatalf("unexpected reservation: %d (%v)", limit, err)
			}
			if _, err := b.Begin(); !errors.Is(err, api.ErrQuotaExceeded) {
				t.Fatalf("overlapping response was admitted: %v", err)
			}
			if err := b.Settle(ctx, providers.Usage{InputTokens: 2, OutputTokens: 1}); !errors.Is(err, api.ErrQuotaExceeded) {
				t.Fatalf("run step limit was ignored: %v", err)
			}
		}
		b.release(ctx)
		next := m.scope
		next.Run = "next"
		want := int64(10)
		if start {
			want = 7
		}
		ticket, err := m.ledger.Reserve(ctx, next, m.limits, quota.Charge{Operation: "new-call", Output: 10})
		if err != nil || ticket.Output != want {
			t.Fatalf("next call reserved %d, want %d (%v)", ticket.Output, want, err)
		}
	}
}

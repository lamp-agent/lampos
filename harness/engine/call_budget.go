package engine

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/quota"
	"github.com/lamp-agent/lampos/providers"
)

const realtimeResponseSlice = 1024

type callBudget struct {
	mu      sync.Mutex
	meter   *runMeter
	ticket  quota.Reservation
	started bool
}

// The ledger can grant a smaller slice, admitting a call with any positive
// balance. Native prompt costs are known only after generation completes.
func (b *callBudget) reserve(ctx context.Context) error {
	cap := tighter(b.meter.limits.MaxCompletionTokens, realtimeResponseSlice)
	ticket, err := b.meter.ledger.Reserve(ctx, b.meter.scope, b.meter.limits, quota.Charge{
		Operation: "native-realtime:" + uuid(), Output: cap,
	})
	if err == nil {
		b.ticket, b.started = ticket, false
	}
	return err
}

func (b *callBudget) Begin() (int64, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.ticket.Output <= 0 || b.started {
		return 0, api.ErrQuotaExceeded
	}
	b.started = true
	return b.ticket.Output, nil
}

func (b *callBudget) Settle(ctx context.Context, usage providers.Usage) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.started || b.ticket.Output <= 0 {
		return api.ErrInvalid
	}
	if err := usage.ValidateAfter(providers.Usage{}); err != nil {
		return err
	}
	// Settle reports an overrun of the reserved slice after charging it. The
	// next atomic reservation determines whether the whole budget is exhausted.
	err := b.meter.ledger.Settle(ctx, b.ticket, usage.InputTokens+usage.OutputTokens)
	if err != nil && !errors.Is(err, api.ErrQuotaExceeded) {
		return err
	}
	b.ticket, b.started = quota.Reservation{}, false
	return b.reserve(ctx)
}

func (b *callBudget) release(ctx context.Context) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.ticket.Output == 0 || b.started {
		return // An in-flight response without a usage receipt retains its hold.
	}
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	_ = b.meter.ledger.Settle(cleanup, b.ticket, 0)
}

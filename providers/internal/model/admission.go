package model

import (
	"context"

	"github.com/lamp-agent/lampos/api"
)

// AcquireSlot bounds concurrent endpoint work. A full local semaphore is a
// capacity decision made before dispatch and must not trigger provider failover.
func AcquireSlot(ctx context.Context, slots chan<- struct{}) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case slots <- struct{}{}:
		return nil
	default:
		return api.ErrQuotaExceeded
	}
}

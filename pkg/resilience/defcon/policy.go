package defcon

import (
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/fault"
)

// CheckWrite is the admission fence for a new run, mutation or allocation.
// Already accepted work can still reconcile its leases and release resources.
func CheckWrite() error {
	if Current() >= SafeReadonly {
		return fault.Maintenance()
	}
	return nil
}

// CheckExternalTool fences mutating transports after resolving their declared
// effect. The final transport call repeats this check after credential lookup.
func CheckExternalTool(effect api.SideEffectClass) error {
	if effect != api.ReadOnly {
		return CheckWrite()
	}
	return nil
}

func (level Level) Fanout(configured int) int {
	if level >= CoreSurvival {
		return min(2, configured)
	}
	return configured
}
func (level Level) EnrichmentTimeout(configured time.Duration) time.Duration {
	if level >= CoreSurvival {
		return min(configured, 100*time.Millisecond)
	}
	return configured
}

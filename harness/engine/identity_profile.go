package engine

import (
	"context"

	"github.com/lamp-agent/lampos/harness"
)

// ResolveExecutionSpec also serves the runtime's grant issuer, including
// recovery before the scheduler has finished starting.
func (cfg *Config) ResolveExecutionSpec(ctx context.Context, session harness.Session, overrides RunOverrides) (HarnessProfile, error) {
	return (&DynamicHarness{cfg: *cfg}).ResolveExecutionSpec(ctx, session, overrides)
}

// ResolveNewExecutionSpec calculates the grant for a proposed child before
// admission. The admission transaction checks its assignment under lock.
func (cfg *Config) ResolveNewExecutionSpec(ctx context.Context, session harness.Session, overrides RunOverrides) (HarnessProfile, error) {
	return (&DynamicHarness{cfg: *cfg}).executionSpec(ctx, session, overrides, true)
}

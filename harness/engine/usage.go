package engine

import (
	"context"
	"fmt"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/providers"
)

// Session maintenance after the terminal commit has no live execution lease.
// Its provider quota still settles independently of the completed run.
type postTurnMaintenanceKey struct{}

// The ledger reserves upper bounds before dispatch. Run usage records only
// provider receipts and admitted logical tool calls under the execution fence.
func (m *runMeter) record(ctx context.Context, op string, u api.RunUsage) error {
	done, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	if err := m.receipts.RecordRunUsage(done, m.claim, op, u); err != nil {
		return fmt.Errorf("%w: record run usage: %w", errCheckpointIO, err)
	}
	return nil
}

func (m *runMeter) recordModel(ctx context.Context, op string, u providers.Usage) error {
	cost, priced, err := u.CostMicros()
	if err != nil {
		return fmt.Errorf("invalid provider receipt: %w", err)
	}
	usage := api.RunUsage{
		InputTokens: u.InputTokens, CachedTokens: u.CachedPromptTokens,
		OutputTokens: u.OutputTokens, CostMicros: cost,
	}
	if !priced {
		usage.UnpricedCalls = 1
	}
	if ifc.IsVerification(ctx) {
		usage.VerifierCalls = 1
	}
	return m.record(ctx, op, usage)
}

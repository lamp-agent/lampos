package contracts

import (
	"crypto/sha256"
	"strings"

	"github.com/lamp-agent/lampos/api"
)

type RunUsageKey struct {
	RunID     string
	Operation [32]byte
}

func ReceiptKey(id, operation string, u api.RunUsage) (RunUsageKey, error) {
	if len(operation) > 512 || strings.TrimSpace(operation) == "" || u.InputTokens < 0 || u.CachedTokens < 0 || u.CachedTokens > u.InputTokens ||
		u.OutputTokens < 0 || u.ToolCalls < 0 || u.CostMicros < 0 || u.ChildRuns != 0 || u.VerifierCalls < 0 || u.UnpricedCalls < 0 {
		return RunUsageKey{}, api.ErrInvalid
	}
	return RunUsageKey{id, sha256.Sum256([]byte(operation))}, nil
}

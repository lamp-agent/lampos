package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strconv"
)

// SideEffectClass describes the registered execution adapter's recovery contract.
type SideEffectClass string

const (
	ReadOnly         SideEffectClass = "READ_ONLY"
	Idempotent       SideEffectClass = "IDEMPOTENT"
	ExternalMutation SideEffectClass = "EXTERNAL_MUTATION"
)

func (c SideEffectClass) Valid() bool {
	return c == ReadOnly || c == Idempotent || c == ExternalMutation
}

// ToolIdempotencyKey identifies a call across all leases for the same run.
// Run IDs are UUIDs and the decimal step number belongs to the saved model turn.
func ToolIdempotencyKey(runID string, stepNo int, callID string) string {
	sum := sha256.Sum256([]byte(runID + ":" + strconv.Itoa(stepNo) + ":" + callID))
	return hex.EncodeToString(sum[:])
}

type toolKeyContext struct{}

func WithToolIdempotencyKey(ctx context.Context, key string) context.Context {
	return context.WithValue(ctx, toolKeyContext{}, key)
}

func ToolIdempotencyKeyFromContext(ctx context.Context) string {
	key, _ := ctx.Value(toolKeyContext{}).(string)
	return key
}

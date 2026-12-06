package api

import (
	"context"
	"testing"
)

func TestToolOperationKeyAcrossLeaseRecovery(t *testing.T) {
	const run = "c31f1e36-c484-4431-a417-5b78ef83e908"
	const want = "cc0eb742ebfb42c8d45bda1a2d9e48daa6a0e7d35659d57e4835140874d40ed0"
	ctx := context.Background()
	key := ToolIdempotencyKey(run, 17, "call_4")
	if key != want || ToolIdempotencyKeyFromContext(WithToolIdempotencyKey(ctx, key)) != want ||
		ToolIdempotencyKeyFromContext(ctx) != "" {
		t.Fatal("incorrect or leaked operation key")
	}
	if ToolIdempotencyKey(run, 18, "call_4") == want || ToolIdempotencyKey(run, 17, "call_5") == want || ToolIdempotencyKey("other", 17, "call_4") == want {
		t.Fatal("operation key ignores logical identity")
	}
}

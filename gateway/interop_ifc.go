package gateway

import (
	"context"

	"github.com/lamp-agent/lampos/harness"
)

// Called by the authenticated runtime adapter after resolving the Agent and
// tenant application policy. No caller-supplied header or message is trusted.
func withUntrustedInterop(ctx context.Context) context.Context {
	return harness.WithUntrustedInterop(ctx)
}

package harness

import "context"

const InteropSource = "interop_external"

type interopSourceKey struct{}

// WithUntrustedInterop is a one-way downgrade applied by authenticated service
// code. It is not an endpoint field, an identity or an authorization grant.
func WithUntrustedInterop(ctx context.Context) context.Context {
	return context.WithValue(ctx, interopSourceKey{}, true)
}

func UntrustedInterop(ctx context.Context) bool {
	return ctx.Value(interopSourceKey{}) == true
}

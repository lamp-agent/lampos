package interop

import (
	"context"
	"net/http"
)

type streamAdmissionKey struct{}

// WithStreamAdmission binds a local gateway reservation to a verified caller.
// No credential, callback or reservation crosses the runtime RPC.
func WithStreamAdmission(ctx context.Context, acquire func(http.ResponseWriter) func()) context.Context {
	return context.WithValue(ctx, streamAdmissionKey{}, acquire)
}

func ReserveStream(ctx context.Context, w http.ResponseWriter) func() {
	if acquire, ok := ctx.Value(streamAdmissionKey{}).(func(http.ResponseWriter) func()); ok {
		return acquire(w)
	}
	// Protocol fixtures and stand-alone adapters may have their own serving host.
	return func() {}
}

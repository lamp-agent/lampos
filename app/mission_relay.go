package app

import (
	"context"
	"errors"
	"io"

	"github.com/lamp-agent/lampos/api/sse"
)

// ReverseProxy aborts the response on a canceled upstream read. Finish a
// deliberate drain at a complete SSE boundary so the outer HTTP server can
// write its retry field. A truncated frame must never receive a delimiter.
type missionRelayBody struct {
	io.ReadCloser
	ctx context.Context
	// Track line endings across arbitrary transport chunk boundaries.
	newline  bool
	boundary bool
}

func (r *missionRelayBody) Read(p []byte) (int, error) {
	n, err := r.ReadCloser.Read(p)
	for _, b := range p[:n] {
		if b == '\r' {
			continue
		}
		r.boundary = r.newline && b == '\n'
		r.newline = b == '\n'
	}
	if err != nil && errors.Is(context.Cause(r.ctx), sse.ErrDraining) {
		if n == 0 && r.boundary {
			return 0, io.EOF
		}
		return n, context.Canceled
	}
	return n, err
}

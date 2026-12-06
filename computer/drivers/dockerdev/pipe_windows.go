//go:build windows

package dockerdev

import (
	"context"
	"net"

	"github.com/Microsoft/go-winio"
)

func pipeDialer(name string) (func(context.Context, string, string) (net.Conn, error), error) {
	return func(ctx context.Context, _, _ string) (net.Conn, error) {
		return winio.DialPipeContext(ctx, `\\.\pipe\`+name)
	}, nil
}

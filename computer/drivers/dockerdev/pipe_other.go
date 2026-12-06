//go:build !windows

package dockerdev

import (
	"context"
	"errors"
	"net"
)

func pipeDialer(string) (func(context.Context, string, string) (net.Conn, error), error) {
	return nil, errors.New("Docker named pipe transport requires Windows")
}

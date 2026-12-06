// Package firecracker runs isolated Linux guests using the Firecracker jailer.
package firecracker

import (
	"context"
	"io"
	"net"
	"sync"

	"github.com/lamp-agent/lampos/computer/drivers"
)

type Config struct {
	Binary, Jailer, Kernel, RootFS, JailDir string
	GuestKey                                []byte
	AllowedOrigins                          []string
	// Reserve this UID/GID range exclusively for jailed VMMs on the node.
	UIDBase, UIDCount int
}

type Driver struct {
	cfg          Config
	parent       string
	originDigest string
	mu           sync.Mutex
	closed       bool
	guards       map[string]func()
}

var _ drivers.HypervisorDriver = (*Driver)(nil)

type dialFunc func(context.Context) (net.Conn, error)

type contextReader struct {
	ctx context.Context
	src io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.src.Read(p)
}

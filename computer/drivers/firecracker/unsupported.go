//go:build !linux

package firecracker

import (
	"context"
	"errors"
	"github.com/lamp-agent/lampos/computer/drivers"
	"io"
	"net"
)

var errUnsupported = errors.New("Firecracker requires Linux KVM and cgroup v2")

func New(Config) (*Driver, error)                                              { return nil, errUnsupported }
func (*Driver) Boot(context.Context, drivers.Spec, io.Reader) error            { return errUnsupported }
func (*Driver) Pause(context.Context, drivers.Spec) error                      { return errUnsupported }
func (*Driver) Resume(context.Context, drivers.Spec) error                     { return errUnsupported }
func (*Driver) Destroy(context.Context, drivers.Spec) error                    { return errUnsupported }
func (*Driver) ExportWorkspace(context.Context, drivers.Spec, io.Writer) error { return errUnsupported }
func (*Driver) DialGuest(context.Context, drivers.Spec) (net.Conn, error)      { return nil, errUnsupported }

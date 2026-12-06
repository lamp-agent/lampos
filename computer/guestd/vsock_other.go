//go:build !linux

package guestd

import (
	"errors"
	"net"
)

func listenVSock(uint32) (net.Listener, error) { return nil, errors.New("guest vsock requires Linux") }

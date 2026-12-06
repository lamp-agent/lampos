package guestd

import (
	"errors"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// Listen accepts configured local transports only. Docker's private bridge
// requires an explicit opt-in and a host publication bound to loopback.
func Listen(address string, privateNetwork bool) (net.Listener, error) {
	kind, addr, ok := strings.Cut(address, ":")
	if !ok {
		return nil, errors.New("invalid guest listener")
	}
	switch kind {
	case "tcp":
		host, _, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, err
		}
		ip := net.ParseIP(host)
		if ip == nil || !(ip.IsLoopback() || privateNetwork && ip.IsUnspecified()) {
			return nil, errors.New("guest TCP listener must be loopback or a private container publication")
		}
		return net.Listen("tcp", addr)
	case "unix":
		if !filepath.IsAbs(addr) {
			return nil, errors.New("guest socket path must be absolute")
		}
		if err := os.MkdirAll(filepath.Dir(addr), 0700); err != nil {
			return nil, err
		}
		l, err := net.Listen("unix", addr)
		if errors.Is(err, syscall.EADDRINUSE) {
			// A process killed before Close leaves its socket in the private
			// control volume. A live peer, a different object or an ambiguous
			// dial failure never authorizes unlinking it.
			st, statErr := os.Lstat(addr)
			if statErr == nil && st.Mode()&os.ModeSocket != 0 && ownedSocket(st) {
				conn, dialErr := net.DialTimeout("unix", addr, 250*time.Millisecond)
				if conn != nil {
					conn.Close()
				}
				now, recheck := os.Lstat(addr)
				if errors.Is(dialErr, syscall.ECONNREFUSED) && recheck == nil && os.SameFile(st, now) {
					if removeErr := os.Remove(addr); removeErr == nil {
						l, err = net.Listen("unix", addr)
					}
				}
			}
		}
		if err != nil {
			return nil, err
		}
		if err = os.Chmod(addr, 0600); err != nil {
			l.Close()
			return nil, err
		}
		return l, nil
	case "vsock":
		port, err := strconv.ParseUint(addr, 10, 32)
		if err != nil || port < 1024 || port == 0xffffffff {
			return nil, errors.New("invalid guest vsock port")
		}
		return listenVSock(uint32(port))
	}
	return nil, errors.New("unsupported guest listener")
}

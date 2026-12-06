//go:build linux

package firecracker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/computer/security"
	"github.com/lamp-agent/lampos/computer/security/egress"
	"golang.org/x/net/netutil"
	"golang.org/x/sys/unix"
)

// Firecracker translates guest connections to host CID 2, port 17382 to
// connect("/run/guest.vsock_17382") inside this VMM's chroot.
const egressSocket = "guest.vsock_17382"

func (d *Driver) newProxy(l location, m instance, create bool) (*egress.Proxy, error) {
	if len(d.cfg.AllowedOrigins) == 0 || m.EgressPolicy != egress.PolicyBinding(d.originDigest, m.Spec.Security) {
		return nil, api.ErrForbidden
	}
	raw, err := json.Marshal(m.Spec.Security)
	if err != nil {
		return nil, err
	}
	return egress.NewWithPolicy(d.cfg.AllowedOrigins, raw, egress.EndpointFile{Path: filepath.Join(l.meta, "proxy-identity.pem"), Create: create})
}

type peerListener struct {
	*net.UnixListener
	uid int
}

func (l peerListener) Accept() (net.Conn, error) {
	for {
		c, err := l.AcceptUnix()
		if err != nil {
			return nil, err
		}
		raw, err := c.SyscallConn()
		var peer *unix.Ucred
		if err == nil {
			err = raw.Control(func(fd uintptr) { peer, _ = unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED) })
		}
		if err == nil && peer != nil && int(peer.Uid) == l.uid {
			return c, nil
		}
		c.Close()
	}
}

// The node's instance lock serializes lifecycle operations across processes.
// A separate control socket, outside the jail, lets a replacement controller
// synchronously stop even a guard still owned by another node process.
func guardCommand(ctx context.Context, l location, command byte) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	c, err := (&net.Dialer{}).DialContext(ctx, "unix", filepath.Join(l.meta, "guard.sock"))
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, unix.ECONNREFUSED) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer c.Close()
	until, _ := ctx.Deadline()
	if err := c.SetDeadline(until); err != nil {
		return false, err
	}
	stop := context.AfterFunc(ctx, func() { c.Close() })
	defer stop()
	if _, err := c.Write([]byte{command}); err != nil {
		return false, err
	}
	var reply [1]byte
	if _, err := io.ReadFull(c, reply[:]); err != nil {
		return false, err
	}
	if reply[0] != command {
		return false, errors.New("invalid Firecracker guard acknowledgement")
	}
	return true, nil
}

func (d *Driver) ensureGuard(ctx context.Context, l location, m instance) error {
	if m.Spec.Security.EgressMode == security.EgressNone {
		return nil
	}
	if len(d.cfg.AllowedOrigins) == 0 || m.EgressPolicy != egress.PolicyBinding(d.originDigest, m.Spec.Security) {
		return errors.Join(api.ErrForbidden, stopGuard(ctx, l, m))
	}
	live, err := guardCommand(ctx, l, 'P')
	if err != nil || live {
		return err
	}
	proxy, err := d.newProxy(l, m, false)
	if err != nil {
		return err
	}
	var cleanup []func()
	cleanup = append(cleanup, proxy.Close)
	defer func() {
		for i := len(cleanup) - 1; i >= 0; i-- {
			cleanup[i]()
		}
	}()
	socket := filepath.Join(l.meta, "proxy.sock")
	control := filepath.Join(l.meta, "guard.sock")
	target := filepath.Join(l.root, "run", egressSocket)
	// No live control socket exists. Recover stale names left after SIGKILL.
	for _, path := range []string{socket, control, target} {
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: socket, Net: "unix"})
	if err != nil {
		return err
	}
	cleanup = append(cleanup, func() { ln.Close() })
	// Set permissions in the host-only directory, then publish the inode into
	// the VMM-writable run directory. Never follow a guest-substituted name.
	if err := os.Chmod(socket, 0600); err != nil {
		return err
	}
	if err := os.Chown(socket, m.UID, m.UID); err != nil {
		return err
	}
	if err := os.Link(socket, target); err != nil {
		return err
	}
	cleanup = append(cleanup, func() { os.Remove(target) })
	ctl, err := net.ListenUnix("unix", &net.UnixAddr{Name: control, Net: "unix"})
	if err != nil {
		return err
	}
	cleanup = append(cleanup, func() { ctl.Close() })
	if err := os.Chmod(control, 0600); err != nil {
		return err
	}

	var handlers sync.RWMutex
	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			handlers.RLock()
			defer handlers.RUnlock()
			proxy.ServeHTTP(w, r)
		}),
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 2 * time.Minute, WriteTimeout: 2 * time.Minute,
		IdleTimeout: 15 * time.Second, MaxHeaderBytes: 32 << 10, ErrorLog: log.New(io.Discard, "", 0),
	}
	served := make(chan struct{})
	lifecycle := sync.OnceFunc(func() {
		proxy.Close() // cancels upstream requests and hijacked TLS sessions
		srv.Close()
		ln.Close()
		<-served
		handlers.Lock()
		handlers.Unlock()
		os.Remove(target)
		d.mu.Lock()
		delete(d.guards, l.meta)
		ctl.Close()
		d.mu.Unlock()
	})
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return net.ErrClosed
	}
	if d.guards == nil {
		d.guards = make(map[string]func())
	}
	d.guards[l.meta] = lifecycle
	d.mu.Unlock()
	go func() {
		_ = srv.Serve(netutil.LimitListener(peerListener{ln, m.UID}, 64))
		close(served)
		lifecycle()
	}()
	go func() {
		defer lifecycle()
		for {
			conn, err := ctl.Accept()
			if err != nil {
				return
			}
			conn.SetDeadline(time.Now().Add(10 * time.Second))
			var cmd [1]byte
			_, err = io.ReadFull(conn, cmd[:])
			if err == nil && (cmd[0] == 'S' || cmd[0] == 'P') {
				if cmd[0] == 'S' {
					lifecycle()
				}
				_, _ = conn.Write(cmd[:])
			}
			conn.Close()
		}
	}()
	cleanup = nil
	return nil
}

func stopGuard(ctx context.Context, l location, m instance) error {
	if m.Spec.Security.EgressMode == security.EgressNone {
		return nil
	}
	if _, err := guardCommand(ctx, l, 'S'); err != nil {
		return fmt.Errorf("stop Firecracker egress guard: %w", err)
	}
	return nil
}

func (d *Driver) Close() error {
	d.mu.Lock()
	d.closed = true
	stops := make([]func(), 0, len(d.guards))
	for _, stop := range d.guards {
		stops = append(stops, stop)
	}
	d.mu.Unlock()
	for _, stop := range stops {
		stop()
	}
	return nil
}

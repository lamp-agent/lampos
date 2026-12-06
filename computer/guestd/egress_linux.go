//go:build linux

package guestd

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"
)

type egressEnvKey struct{}

const egressSocket = "/run/lamp/egress.sock"
const egressPEM = "/run/lamp/egress-roots.pem"
const egressAddr = "127.0.0.1:17382"
const egressPublicDir = "/tmp/lamp-egress"

// WithFilteredEgress exposes the instance's provisioned proxy on loopback
// only. The transport is selected by the trusted image initializer.
func WithFilteredEgress(parent context.Context) (context.Context, func(), error) {
	if os.Geteuid() != 0 {
		return nil, nil, errors.New("filtered guest relay requires guest root")
	}
	nics, err := net.Interfaces()
	if err != nil {
		return nil, nil, err
	}
	for _, nic := range nics {
		if nic.Flags&net.FlagLoopback == 0 {
			return nil, nil, errors.New("filtered guest requires a loopback-only network namespace")
		}
	}
	for _, dir := range []string{"/run", "/run/lamp"} {
		if err = ownedDir(dir); err != nil {
			return nil, nil, err
		}
	}
	var tmp unix.Stat_t
	if err = unix.Lstat("/tmp", &tmp); err != nil {
		return nil, nil, err
	}
	if tmp.Uid != 0 || tmp.Mode&unix.S_IFMT != unix.S_IFDIR || tmp.Mode&unix.S_ISVTX == 0 {
		return nil, nil, errors.New("guest /tmp must be root-owned and sticky")
	}
	addr := egressAddr
	endpoint := relayEndpoint{socket: egressSocket, roots: egressPEM}
	switch os.Getenv("LAMP_GUEST_EGRESS_TRANSPORT") {
	case "":
	case "tls-unix":
		endpoint.peer = "/run/lamp/egress-peer.pem"
	case "vsock":
		if err := ownedDir("/run/lamp/config"); err != nil {
			return nil, nil, err
		}
		endpoint = relayEndpoint{roots: "/run/lamp/config/egress_trust.pem"}
		addr = "127.0.0.1:0"
	default:
		return nil, nil, errors.New("unknown guest egress transport")
	}
	return startEgress(parent, addr, endpoint, egressPublicDir, time.Second)
}

func ownedDir(path string) error {
	var st unix.Stat_t
	if err := unix.Lstat(path, &st); err != nil {
		return err
	}
	if st.Uid != 0 || st.Mode&unix.S_IFMT != unix.S_IFDIR || st.Mode&022 != 0 {
		return errors.New("untrusted guest relay directory")
	}
	return nil
}

// Read an immutable root-controlled public bundle. A nonblocking, no-follow
// open also avoids waiting on a substituted FIFO.
func readTrust(path string, limit int64) ([]byte, error) {
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), path)
	defer f.Close()
	var st unix.Stat_t
	if err = unix.Fstat(fd, &st); err != nil {
		return nil, err
	}
	if st.Uid != 0 || st.Mode&unix.S_IFMT != unix.S_IFREG || st.Mode&022 != 0 || st.Nlink != 1 || st.Size > limit {
		return nil, errors.New("invalid guest relay trust file")
	}
	b, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(b)) > limit {
		return nil, errors.New("guest relay trust file too large")
	}
	return b, nil
}
func trustPins(bundle []byte) (string, time.Time, error) {
	var pins []string
	var expires time.Time
	for rest := bytes.TrimSpace(bundle); len(rest) > 0; {
		if !bytes.HasPrefix(rest, []byte("-----BEGIN CERTIFICATE-----")) || len(pins) >= 64 {
			return "", expires, errors.New("invalid guest proxy certificate data")
		}
		block, tail := pem.Decode(rest)
		if block == nil || block.Type != "CERTIFICATE" || len(block.Headers) != 0 {
			return "", expires, errors.New("invalid guest proxy certificate PEM")
		}
		c, err := x509.ParseCertificate(block.Bytes)
		if err != nil || c.IsCA || c.KeyUsage&x509.KeyUsageCertSign != 0 || len(c.DNSNames)+len(c.IPAddresses) == 0 || !slices.Contains(c.ExtKeyUsage, x509.ExtKeyUsageServerAuth) || time.Now().Before(c.NotBefore) || !time.Now().Before(c.NotAfter) {
			return "", expires, errors.New("expected a current guest proxy endpoint certificate")
		}
		for _, dns := range c.DNSNames {
			if dns == "" || strings.Contains(dns, "*") {
				return "", expires, errors.New("wildcard guest proxy certificate")
			}
		}
		h := sha256.Sum256(c.RawSubjectPublicKeyInfo)
		pins = append(pins, base64.StdEncoding.EncodeToString(h[:]))
		if expires.IsZero() || c.NotAfter.Before(expires) {
			expires = c.NotAfter
		}
		rest = bytes.TrimSpace(tail)
	}
	return strings.Join(pins, ","), expires, nil
}
func publishTrust(dir string, b []byte) error {
	if err := os.Mkdir(dir, 0755); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	if err := ownedDir(dir); err != nil {
		return err
	}
	if err := os.Chmod(dir, 0755); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".public-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(b)
	if err == nil {
		err = f.Chmod(0444)
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	return os.Rename(f.Name(), filepath.Join(dir, "roots.pem"))
}

type relayEndpoint struct {
	socket, roots, peer string
}

type relayState struct {
	leaf, peer string
	dev, ino   uint64
}

func (e relayEndpoint) inspect() (relayState, error) {
	var state relayState
	if e.socket != "" {
		var st unix.Stat_t
		if err := unix.Lstat(e.socket, &st); err != nil {
			return state, err
		}
		if st.Uid != 0 || st.Mode&unix.S_IFMT != unix.S_IFSOCK || st.Mode&077 != 0 {
			return state, errors.New("invalid guest egress socket")
		}
		state.dev, state.ino = uint64(st.Dev), st.Ino
	}
	if e.peer != "" {
		b, err := readTrust(e.peer, 128<<10)
		if err != nil {
			return state, err
		}
		state.peer = string(b)
	}
	b, err := readTrust(e.roots, 128<<10)
	state.leaf = string(b)
	return state, err
}

func startEgress(parent context.Context, addr string, endpoint relayEndpoint, public string, monitorInterval time.Duration) (context.Context, func(), error) {
	var state relayState
	ready, stop := context.WithTimeout(parent, 15*time.Second)
	defer stop()
	for {
		var err error
		state, err = endpoint.inspect()
		if err == nil {
			break
		}
		if !errors.Is(err, os.ErrNotExist) {
			return nil, nil, err
		}
		select {
		case <-ready.Done():
			return nil, nil, errors.New("guest egress endpoint unavailable")
		case <-time.After(50 * time.Millisecond):
		}
	}
	dial, err := endpoint.dialer(state)
	if err != nil {
		return nil, nil, err
	}
	if endpoint.peer != "" || endpoint.socket == "" {
		// Verify that runsc's host-UDS mode or the VMM's outbound socket
		// is available before publishing guestd's authenticated readiness.
		attempt, cancel := context.WithTimeout(ready, 3*time.Second)
		probe, err := dial(attempt)
		cancel()
		if err != nil {
			return nil, nil, err
		}
		probe.Close()
	}
	pins, expires, err := trustPins([]byte(state.leaf))
	if err != nil {
		return nil, nil, err
	}
	systemRoots, err := readTrust("/etc/ssl/certs/ca-certificates.crt", 2<<20)
	if err != nil {
		return nil, nil, err
	}
	bundle := append(append(systemRoots, '\n'), state.leaf...)
	if err = publishTrust(public, bundle); err != nil {
		return nil, nil, err
	}
	l, err := (&net.ListenConfig{}).Listen(parent, "tcp4", addr)
	if err != nil {
		return nil, nil, err
	}
	proxy := "http://" + l.Addr().String()
	cert := filepath.Join(public, "roots.pem")
	env := []string{
		"LAMP_GUEST_FILTERED_EGRESS=1", "LAMP_GUEST_EGRESS_SPKI=" + pins,
		"HTTP_PROXY=" + proxy, "HTTPS_PROXY=" + proxy, "http_proxy=" + proxy, "https_proxy=" + proxy,
		"NO_PROXY=127.0.0.1,localhost", "no_proxy=127.0.0.1,localhost",
		"SSL_CERT_FILE=" + cert, "REQUESTS_CA_BUNDLE=" + cert, "CURL_CA_BUNDLE=" + cert, "NODE_EXTRA_CA_CERTS=" + cert,
	}
	ctx, cancel := context.WithCancelCause(context.WithValue(parent, egressEnvKey{}, env))
	closed := make(chan struct{})
	go func() { <-ctx.Done(); l.Close(); close(closed) }()
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(monitorInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				current, err := endpoint.inspect()
				if err != nil || current != state || !expires.IsZero() && !time.Now().Before(expires) {
					cancel(errors.New("guest egress policy changed"))
					return
				}
			}
		}
	}()
	go func() {
		defer wg.Done()
		slots := make(chan struct{}, 32)
		var connections sync.WaitGroup
		defer connections.Wait()
		for {
			c, err := l.Accept()
			if err != nil {
				if ctx.Err() == nil {
					cancel(errors.New("guest egress listener stopped"))
				}
				return
			}
			select {
			case slots <- struct{}{}:
				connections.Add(1)
				go func() { defer connections.Done(); defer func() { <-slots }(); relay(ctx, c, dial) }()
			default:
				c.Close()
			}
		}
	}()
	return ctx, func() { cancel(context.Canceled); <-closed; wg.Wait() }, nil
}
func (e relayEndpoint) dialer(state relayState) (func(context.Context) (net.Conn, error), error) {
	if e.socket == "" {
		return dialHostEgress, nil
	}
	if e.peer != "" {
		// Host UDS peers live outside the runsc PID/user namespace. Authenticate
		// possession of the guard key using only its provisioned public leaf.
		roots := x509.NewCertPool()
		if _, _, err := trustPins([]byte(state.peer)); err != nil || !roots.AppendCertsFromPEM([]byte(state.peer)) {
			return nil, errors.New("invalid guest egress guard identity")
		}
		d := tls.Dialer{Config: &tls.Config{RootCAs: roots, ServerName: "localhost", MinVersion: tls.VersionTLS13}}
		return func(ctx context.Context) (net.Conn, error) { return d.DialContext(ctx, "unix", e.socket) }, nil
	}
	return func(ctx context.Context) (net.Conn, error) {
		up, err := (&net.Dialer{}).DialContext(ctx, "unix", e.socket)
		if err != nil {
			return nil, err
		}
		raw, err := up.(*net.UnixConn).SyscallConn()
		var peer *unix.Ucred
		if err == nil {
			err = raw.Control(func(fd uintptr) { peer, _ = unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED) })
		}
		if err != nil || peer == nil || peer.Uid != 0 {
			up.Close()
			return nil, errors.New("untrusted guest egress Unix peer")
		}
		return up, nil
	}, nil
}

func relay(ctx context.Context, down net.Conn, dial func(context.Context) (net.Conn, error)) {
	defer down.Close()
	attempt, cancel := context.WithTimeout(ctx, 3*time.Second)
	up, err := dial(attempt)
	cancel()
	if err != nil {
		return
	}
	defer up.Close()
	deadline := time.Now().Add(5 * time.Minute)
	down.SetDeadline(deadline)
	up.SetDeadline(deadline)
	stop := context.AfterFunc(ctx, func() { down.Close(); up.Close() })
	defer stop()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = io.Copy(up, down)
		if half, ok := up.(interface{ CloseWrite() error }); ok {
			_ = half.CloseWrite()
		}
	}()
	io.Copy(down, up)
	down.(*net.TCPConn).CloseWrite()
	down.Close()
	up.Close()
	<-done
}

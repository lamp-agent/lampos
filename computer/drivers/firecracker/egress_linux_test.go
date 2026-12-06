//go:build linux

package firecracker

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/computer/drivers"
	"github.com/lamp-agent/lampos/computer/security"
	"github.com/lamp-agent/lampos/computer/security/egress"
)

func TestFilteredVsockGuardLifecycle(t *testing.T) {
	// Real sockaddr_un paths must fit 107 bytes, independent of the test name.
	dir, err := os.MkdirTemp("", "fc-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	cfg := Config{JailDir: dir, UIDBase: os.Geteuid(), UIDCount: 1, AllowedOrigins: []string{"https://example.com"}, GuestKey: bytes.Repeat([]byte{2}, 32)}
	d := &Driver{cfg: cfg, originDigest: egress.OriginDigest(cfg.AllowedOrigins)}
	t.Cleanup(func() { d.Close() })
	s := drivers.Spec{Owner: api.Scope{TenantID: "t", UserID: "u"}, NodeID: "local", SandboxID: "test", Generation: 1, Fence: 1, Security: security.Default()}
	s.Security.EgressMode = security.EgressFiltered
	l := d.loc(s)
	for _, p := range []string{filepath.Join(l.root, "run"), l.meta, filepath.Join(dir, "uids")} {
		if err := os.MkdirAll(p, 0700); err != nil {
			t.Fatal(err)
		}
	}
	m := instance{Spec: s, UID: os.Geteuid(), Phase: "warm", EgressPolicy: egress.PolicyBinding(d.originDigest, s.Security)}
	if err := store(l, m); err != nil {
		t.Fatal(err)
	}
	p, err := d.newProxy(l, m, true)
	if err != nil {
		t.Fatal(err)
	}
	trust := p.TrustPEM()
	p.Close()
	ctx := t.Context()
	if err = d.ensureGuard(ctx, l, m); err != nil {
		t.Fatal(err)
	}
	endpoint := filepath.Join(l.root, "run", egressSocket)
	proxyURL, _ := url.Parse("http://proxy")
	transport := &http.Transport{Proxy: http.ProxyURL(proxyURL), DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", endpoint)
	}}
	defer transport.CloseIdleConnections()
	client := http.Client{Transport: transport, Timeout: 3 * time.Second}
	for _, dest := range []string{"http://example.com", "http://denied.example.org", "http://10.1.2.3", "http://169.254.169.254"} {
		resp, err := client.Get(dest)
		if err != nil {
			t.Fatal(err)
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusForbidden {
			t.Fatalf("%s received %s", dest, resp.Status)
		}
	}
	connect := func() net.Conn {
		t.Helper()
		c, err := net.Dial("unix", endpoint)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		c.SetDeadline(time.Now().Add(3 * time.Second))
		fmt.Fprint(c, "CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\n\r\n")
		resp, err := http.ReadResponse(bufio.NewReader(c), &http.Request{Method: "CONNECT"})
		if err != nil || resp.StatusCode != 200 {
			t.Fatal("allowlisted TLS endpoint", resp, err)
		}
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM(trust) {
			t.Fatal("invalid provisioned trust")
		}
		secure := tls.Client(c, &tls.Config{RootCAs: roots, ServerName: "example.com", MinVersion: tls.VersionTLS12})
		if err := secure.HandshakeContext(ctx); err != nil {
			t.Fatal(err)
		}
		return secure
	}
	second := &Driver{cfg: cfg, originDigest: d.originDigest}
	t.Cleanup(func() { second.Close() })
	// A new adapter must retire the original listener and hijacked sessions.
	pending := connect()
	if err := second.Pause(ctx, s); err != nil {
		t.Fatal(err)
	}
	assertStopped := func() {
		t.Helper()
		for _, path := range []string{endpoint, filepath.Join(l.meta, "proxy.sock"), filepath.Join(l.meta, "guard.sock")} {
			if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("stale listener %s: %v", path, err)
			}
		}
	}
	assertStopped()
	var one [1]byte
	if _, err := pending.Read(one[:]); err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("existing CONNECT session survived pause: %v", err)
	}
	if err := second.ensureGuard(ctx, l, m); err != nil {
		t.Fatal(err)
	}
	connect().Close() // same certificate in the immutable guest drive after resume
	m.Phase = "hot"
	if err := store(l, m); err != nil {
		t.Fatal(err)
	}
	boot, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	if err := d.Boot(boot, s, nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("boot without a healthy VMM: %v", err)
	}
	assertStopped()
	if err := second.ensureGuard(ctx, l, m); err != nil {
		t.Fatal(err)
	}
	if err := d.Destroy(ctx, s); err != nil {
		t.Fatal(err)
	}
	assertStopped()
}

func TestFilteredArchivePolicyCompatibility(t *testing.T) {
	mode := security.Default()
	mode.EgressMode = security.EgressFiltered
	policy := egress.PolicyBinding(egress.OriginDigest([]string{"https://example.com"}), mode)
	path := filepath.Join(t.TempDir(), "egress-policy")
	if !errors.Is(verifyPolicy(path, policy), api.ErrForbidden) || verifyPolicy(path, security.EgressNone) != nil {
		t.Fatal("unbound legacy snapshots must be offline only")
	}
	if err := os.WriteFile(path, []byte(policy), 0600); err != nil {
		t.Fatal(err)
	}
	if err := verifyPolicy(path, policy); err != nil {
		t.Fatal(err)
	}
	for _, incompatible := range []string{"none", egress.PolicyBinding(egress.OriginDigest([]string{"https://example.org"}), mode)} {
		if !errors.Is(verifyPolicy(path, incompatible), api.ErrForbidden) {
			t.Fatal("incompatible origin policy accepted")
		}
	}
	mode.MaxEgressBps++
	changed := egress.PolicyBinding(egress.OriginDigest([]string{"https://example.com"}), mode)
	if changed == policy || !errors.Is(verifyPolicy(path, changed), api.ErrForbidden) {
		t.Fatal("bandwidth policy changed across restore")
	}
}

func TestFilteredConfigDrive(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("private Firecracker volumes require chown")
	}
	for _, tool := range []string{"/usr/sbin/mke2fs", "/usr/sbin/debugfs"} {
		if _, err := os.Stat(tool); err != nil {
			t.Skip(tool, err)
		}
	}
	base := t.TempDir()
	image := filepath.Join(base, "base.img")
	if err := os.WriteFile(image, nil, 0444); err != nil {
		t.Fatal(err)
	}
	cfg := Config{Kernel: image, RootFS: image, GuestKey: bytes.Repeat([]byte{3}, 32), AllowedOrigins: []string{"https://example.com"}, JailDir: base}
	d := &Driver{cfg: cfg, originDigest: egress.OriginDigest(cfg.AllowedOrigins)}
	s := drivers.Spec{Owner: api.Scope{TenantID: "t", UserID: "u"}, NodeID: "test", SandboxID: "test", Generation: 1, Fence: 1, Security: security.Default()}
	s.Security.DiskQuotaMB = 8
	s.Security.EgressMode = security.EgressFiltered
	m := instance{Spec: s, UID: 200000, Phase: "building", EgressPolicy: egress.PolicyBinding(d.originDigest, s.Security)}
	l := d.loc(s)
	if err := os.MkdirAll(l.meta, 0700); err != nil {
		t.Fatal(err)
	}
	if err := d.prepare(t.Context(), l, m, nil); err != nil {
		t.Fatal(err)
	}
	read := func(drive, file string) []byte {
		t.Helper()
		b, err := exec.CommandContext(t.Context(), "/usr/sbin/debugfs", "-R", "cat "+file, filepath.Join(l.root, drive+".ext4")).Output()
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	proxy, err := d.newProxy(l, m, false)
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Close()
	trust := read("config", "/egress_trust.pem")
	if !bytes.Equal(trust, proxy.TrustPEM()) || bytes.Contains(trust, []byte("PRIVATE KEY")) || !strings.HasPrefix(string(trust), "-----BEGIN CERTIFICATE-----") {
		t.Fatal("config drive must contain only the matching public endpoint certificate")
	}
	if string(read("config", "/egress_mode")) != security.EgressFiltered || string(read("workspace", "/.lamp-state/egress-policy")) != m.EgressPolicy {
		t.Fatal("provisioned egress mode or binding disagrees with the guard")
	}
}

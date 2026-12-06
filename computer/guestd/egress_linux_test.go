//go:build linux

package guestd

import (
	"bufio"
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
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/computer/security/egress"
)

func TestGuestRelayLeafTrust(t *testing.T) {
	https, err := egress.New([]string{"https://example.com:443"})
	if err != nil {
		t.Fatal(err)
	}
	defer https.Close()
	b := https.TrustPEM()
	p, _, err := trustPins(b)
	if err != nil {
		t.Fatal(err)
	}
	block, _ := pem.Decode(b)
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(cert.RawSubjectPublicKeyInfo)
	if p != base64.StdEncoding.EncodeToString(sum[:]) {
		t.Fatal("wrong pin")
	}
	if p, expiry, err := trustPins(nil); err != nil || p != "" || !expiry.IsZero() {
		t.Fatal("HTTP-only sidecar not accepted")
	}
	ts := httptest.NewTLSServer(nil)
	defer ts.Close()
	for _, invalid := range [][]byte{[]byte("garbage"), append(bytes.Clone(b), []byte("extra data")...), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: cert.Raw}), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ts.Certificate().Raw})} {
		if _, _, err := trustPins(invalid); err == nil {
			t.Fatal("non-endpoint trust accepted")
		}
	}
}

func TestRunscGuardAuthenticatesBeforeReadinessAndEnforcesOrigins(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("root-owned guest control volume")
	}
	d, err := os.MkdirTemp("", "lamp-runsc-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(d)
	endpoint := relayEndpoint{socket: filepath.Join(d, "guard.sock"), roots: filepath.Join(d, "leaf.pem"), peer: filepath.Join(d, "peer.pem")}
	p, err := egress.New([]string{"https://approved.example.org"})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	key, public, err := egress.NewGuardIdentity()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(endpoint.peer, public, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(endpoint.roots, p.TrustPEM(), 0600); err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("unix", endpoint.socket)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if err := os.Chmod(endpoint.socket, 0600); err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: p, ReadHeaderTimeout: time.Second}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = srv.Serve(tls.NewListener(l, &tls.Config{Certificates: []tls.Certificate{key}, MinVersion: tls.VersionTLS13}))
	}()
	defer func() { srv.Close(); <-done }()
	bundleDir := filepath.Join(d, "public")
	ctx, stop, err := startEgress(t.Context(), "127.0.0.1:0", endpoint, bundleDir, 10*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	env := ctx.Value(egressEnvKey{}).([]string)
	if !slices.Contains(env, "NO_PROXY=127.0.0.1,localhost") {
		t.Fatal("missing loopback bypass")
	}
	bundle, err := os.ReadFile(filepath.Join(bundleDir, "roots.pem"))
	if err != nil || !bytes.Contains(bundle, p.TrustPEM()) || bytes.Contains(bundle, public) || len(bundle) <= len(p.TrustPEM()) {
		t.Fatal("guest trust bundle must contain the system roots and origin leaf")
	}
	var proxyURL *url.URL
	for _, setting := range env {
		if value, ok := strings.CutPrefix(setting, "HTTPS_PROXY="); ok {
			proxyURL, err = url.Parse(value)
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	if proxyURL == nil || proxyURL.Hostname() != "127.0.0.1" {
		t.Fatal("missing loopback proxy")
	}
	client := &http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(proxyURL)}, Timeout: 2 * time.Second}
	defer client.CloseIdleConnections()
	for _, addr := range []string{"http://elsewhere.example.org/", "http://10.0.0.2/", "http://169.254.169.254/"} {
		r, err := client.Get(addr)
		if err != nil {
			t.Fatal(err)
		}
		r.Body.Close()
		if r.StatusCode != http.StatusForbidden {
			t.Fatalf("expected guard denial for %s, got %d", addr, r.StatusCode)
		}
	}
	// Exercise a permitted, scoped CONNECT over TLS/UDS without relying on
	// public DNS or upstream service availability in the default suite.
	conn, err := net.DialTimeout("tcp", proxyURL.Host, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(2 * time.Second))
	_, err = io.WriteString(conn, "CONNECT approved.example.org:443 HTTP/1.1\r\nHost: approved.example.org:443\r\n\r\n")
	if err != nil {
		t.Fatal(err)
	}
	status, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodConnect})
	if err != nil || status.StatusCode != http.StatusOK {
		t.Fatalf("approved CONNECT status: %v, %v", status, err)
	}
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(bundle)
	inner := tls.Client(conn, &tls.Config{RootCAs: roots, ServerName: "approved.example.org", MinVersion: tls.VersionTLS12})
	if err := inner.HandshakeContext(t.Context()); err != nil {
		t.Fatal(err)
	}
	_, wrong, err := egress.NewGuardIdentity()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(endpoint.peer, wrong, 0600); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ctx.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("replacement of guard identity left a live relay")
	}
	stop()
	if _, _, err := startEgress(t.Context(), "127.0.0.1:0", endpoint, bundleDir, time.Second); err == nil {
		t.Fatal("guest became ready without proof of possession of the provisioned peer key")
	}
}
func TestGuestRelayStreamAndRevocation(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("root-owned guest sockets")
	}
	d, err := os.MkdirTemp("", "lamp-relay-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(d)
	sock, roots, pub := filepath.Join(d, "proxy.sock"), filepath.Join(d, "leaf.pem"), filepath.Join(d, "public")
	uds, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	defer uds.Close()
	if err = os.Chmod(sock, 0600); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(roots, nil, 0644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HTTPS_PROXY", "http://unrelated.invalid")
	t.Setenv("LAMP_GUEST_EGRESS_SPKI", "ignored")
	ctx, closeRelay, err := startEgress(t.Context(), "127.0.0.1:0", relayEndpoint{socket: sock, roots: roots}, pub, 10*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	defer closeRelay()
	cmd, err := prepareJobProcess(ctx, d, []string{"/usr/bin/true"})
	if err != nil {
		t.Fatal(err)
	}
	addr := ""
	for _, v := range cmd.Env {
		if a, ok := strings.CutPrefix(v, "HTTPS_PROXY=http://"); ok {
			addr = a
		}
	}
	if !strings.HasPrefix(addr, "127.0.0.1:") || !slices.Contains(cmd.Env, "SSL_CERT_FILE="+filepath.Join(pub, "roots.pem")) || !slices.Contains(cmd.Env, "LAMP_GUEST_EGRESS_SPKI=") {
		t.Fatal("missing verified process environment")
	}
	offline, err := prepareJobProcess(t.Context(), d, []string{"/usr/bin/true"})
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range offline.Env {
		if strings.Contains(v, "PROXY") || strings.Contains(v, "EGRESS") {
			t.Fatal("proxy leaked into offline guest")
		}
	}
	info, err := os.Lstat(filepath.Join(pub, "roots.pem"))
	if err != nil || info.Mode().Perm() != 0444 {
		t.Fatal("root public bundle mode", err)
	}
	connected := make(chan net.Conn, 1)
	go func() { c, _ := uds.Accept(); connected <- c }()
	client, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	var server net.Conn
	select {
	case server = <-connected:
	case <-time.After(time.Second):
		t.Fatal("Unix endpoint unavailable")
	}
	defer server.Close()
	read := func(from, to net.Conn, s string) {
		t.Helper()
		from.SetWriteDeadline(time.Now().Add(time.Second))
		to.SetReadDeadline(time.Now().Add(time.Second))
		if _, err := io.WriteString(from, s); err != nil {
			t.Fatal(err)
		}
		b := make([]byte, len(s))
		if _, err := io.ReadFull(to, b); err != nil || string(b) != s {
			t.Fatal("relay", err)
		}
	}
	read(client, server, "request")
	read(server, client, "response")
	if err = os.WriteFile(roots, []byte("replaced"), 0644); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ctx.Done():
		if errors.Is(context.Cause(ctx), context.Canceled) {
			t.Fatal("missing revocation cause")
		}
	case <-time.After(time.Second):
		t.Fatal("live relay retained stale trust")
	}
	closeRelay()
	var b [1]byte
	if _, err = client.Read(b[:]); err == nil {
		t.Fatal("active stream survived revocation")
	}
	if c, e := net.DialTimeout("tcp", addr, time.Second); e == nil {
		c.Close()
		t.Fatal("revoked listener admitted new connection")
	}
}

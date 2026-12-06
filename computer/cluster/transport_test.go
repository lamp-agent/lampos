package cluster

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/computer/scheduler"
	"github.com/lamp-agent/lampos/computer/security"
)

type testCertificateAuthority struct {
	key    ed25519.PrivateKey
	ca     *x509.Certificate
	caFile string
}

func heartbeatCA(t *testing.T) testCertificateAuthority {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "Fixture CA"}, NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	der, err := x509.CreateCertificate(rand.Reader, ca, ca, pub, priv)
	if err != nil {
		t.Fatal(err)
	}
	caFile := filepath.Join(t.TempDir(), "ca.pem")
	if err = os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0600); err != nil {
		t.Fatal(err)
	}
	return testCertificateAuthority{priv, ca, caFile}
}

func (c testCertificateAuthority) issue(t *testing.T, role string) TLSFiles {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	uri, err := url.Parse("lamp://cluster/" + role)
	if err != nil {
		t.Fatal(err)
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 120))
	if err != nil {
		t.Fatal(err)
	}
	leaf := &x509.Certificate{SerialNumber: serial, Subject: pkix.Name{CommonName: role}, NotBefore: c.ca.NotBefore, NotAfter: c.ca.NotAfter,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth}, KeyUsage: x509.KeyUsageDigitalSignature,
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}, URIs: []*url.URL{uri}}
	der, err := x509.CreateCertificate(rand.Reader, leaf, c.ca, pub, c.key)
	if err != nil {
		t.Fatal(err)
	}
	pk, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	out := TLSFiles{filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem"), c.caFile}
	if err = os.WriteFile(out.CertFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0600); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(out.KeyFile, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pk}), 0600); err != nil {
		t.Fatal(err)
	}
	return out
}

func startTransport(t *testing.T, role string, cert TLSFiles, h http.Handler) string {
	t.Helper()
	reserve, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := reserve.Addr().String()
	reserve.Close()
	ctx, cancel := context.WithCancel(t.Context())
	ready := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- serveHTTP(ctx, ServeConfig{Role: role, Listen: addr, TLS: cert}, h, func() { close(ready) })
	}()
	select {
	case <-ready:
	case err := <-done:
		cancel()
		t.Fatal(err)
	case <-time.After(5 * time.Second):
		cancel()
		t.Fatal("TLS listener timed out")
	}
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	return "https://" + addr
}

func TestHeartbeatVerifiedTLSAndWorkerCapacity(t *testing.T) {
	ca := heartbeatCA(t)
	control := ca.issue(t, "controller")
	nodeCert := ca.issue(t, "node/a")
	store, err := scheduler.NewMemory(scheduler.Config{})
	if err != nil {
		t.Fatal(err)
	}
	settings := &ControlConfig{Nodes: map[string]string{"a": "node-a", "b": "node-b"}}
	pulses := make(chan bool, 8)
	handler := withHeartbeat(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusAccepted) }), settings, "", store, func(report heartbeatPayload) {
		b, driver := report.DiskPressure, report.Driver
		if driver != "firecracker" {
			t.Errorf("unexpected driver %q", driver)
		}
		pulses <- b
	})
	origin := startTransport(t, "control", control, handler)
	newClient := func(cert TLSFiles) *http.Client {
		c, err := clusterHTTPClient(ServeConfig{Role: "node", TLS: cert})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(c.CloseIdleConnections)
		return c
	}
	c := newClient(nodeCert)
	n := scheduler.Node{ID: "a", Capacity: scheduler.Resources{CPUMillis: 4000, MemoryBytes: 1 << 30, DiskBytes: 1 << 30}, OtherUsed: scheduler.Resources{CPUMillis: 100, DiskBytes: 100}, ActiveSandboxes: 1, MemoryPressure: true}
	sec := security.Default()
	if err = sendHeartbeat(t.Context(), c, origin, "", n, true, sec, "firecracker"); err != nil {
		t.Fatal(err)
	}
	if !<-pulses {
		t.Fatal("lost pressure notice")
	}
	rows, err := store.Nodes(t.Context())
	if err != nil || len(rows) != 1 || rows[0].Node != n {
		t.Fatal(rows, err)
	}
	last := rows[0].LastHeartbeat
	bad := sec
	bad.PIDsMax++
	if err = sendHeartbeat(t.Context(), c, origin, "", n, false, bad, "firecracker"); err == nil {
		t.Fatal("different worker quota admitted")
	}
	n.ID = "b"
	if err = sendHeartbeat(t.Context(), c, origin, "", n, false, sec, "firecracker"); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("node identity mismatch", err)
	}
	n.ID = "a"
	if err = sendHeartbeat(t.Context(), newClient(control), origin, "", n, false, sec, "firecracker"); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("controller authenticated as node", err)
	}
	if err = sendHeartbeat(t.Context(), c, startTransport(t, "control", ca.issue(t, "node/b"), handler), "", n, false, sec, "firecracker"); err == nil {
		t.Fatal("heartbeat sent to certificate with different role")
	}
	rows, err = store.Nodes(t.Context())
	if err != nil || len(rows) != 1 || rows[0].LastHeartbeat != last || len(pulses) != 0 {
		t.Fatal("rejected heartbeat changed state")
	}
	if err = sendHeartbeat(t.Context(), c, origin, "", n, false, sec, "firecracker"); err != nil {
		t.Fatal(err)
	}
	if <-pulses {
		t.Fatal("pressure did not clear")
	}

	cfg, err := nodeCert.config()
	if err != nil {
		t.Fatal(err)
	}
	anon := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: cfg.RootCAs, MinVersion: tls.VersionTLS12}}}
	defer anon.CloseIdleConnections()
	res, err := anon.Get(origin + "/v1/hands/other")
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusAccepted {
		t.Fatal("existing public handler unreachable")
	}
	res, err = anon.Post(origin+heartbeatPath, "application/json", bytes.NewReader([]byte("{}")))
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != 403 {
		t.Fatal("heartbeat missing client identity", res.StatusCode)
	}
	strict := startTransport(t, "node", nodeCert, http.NotFoundHandler())
	if res, err = anon.Get(strict); err == nil {
		res.Body.Close()
		t.Fatal("node accepted connection without controller cert")
	}
}

func TestHeartbeatDevelopmentOriginAndIdentity(t *testing.T) {
	store, err := scheduler.NewMemory(scheduler.Config{})
	if err != nil {
		t.Fatal(err)
	}
	c, err := clusterHTTPClient(ServeConfig{Role: "node", DevBearer: true})
	if err != nil {
		t.Fatal(err)
	}
	defer c.CloseIdleConnections()
	const key = "local-test"
	h := withHeartbeat(http.NotFoundHandler(), &ControlConfig{Nodes: map[string]string{"a": "local"}}, key, store, nil)
	s := httptest.NewServer(h)
	defer s.Close()
	n := scheduler.Node{ID: "a", DataRegion: "sg", Capacity: scheduler.Resources{CPUMillis: 1, MemoryBytes: 1, DiskBytes: 1}}
	if err = sendHeartbeat(t.Context(), c, s.URL, key, n, false, security.Default(), "firecracker"); err != nil {
		t.Fatal(err)
	}
	if registered, err := store.Nodes(t.Context()); err != nil || len(registered) != 1 || registered[0].DataRegion != "sg" {
		t.Fatalf("lost registered region %+v %v", registered, err)
	}
	if err = sendHeartbeat(t.Context(), c, "http://localhost", key, n, false, security.Default(), "firecracker"); err == nil {
		t.Fatal("accepted unresolved development hostname")
	}
	redirect := httptest.NewServer(http.RedirectHandler(s.URL+heartbeatPath, 307))
	defer redirect.Close()
	if err = sendHeartbeat(t.Context(), c, redirect.URL, key, n, false, security.Default(), "firecracker"); err == nil {
		t.Fatal("followed redirect")
	}
	body, _ := json.Marshal(heartbeatPayload{ID: "a", CPU: 1, Memory: 1, Disk: 1, WorkerSecurity: security.Default()})
	req := httptest.NewRequest("POST", heartbeatPath, bytes.NewReader(body))
	req.RemoteAddr = "192.0.2.1:1234"
	req.Header.Set("Authorization", "Bearer "+key)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != 403 {
		t.Fatal(w.Code)
	}
}

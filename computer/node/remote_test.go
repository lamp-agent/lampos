package node

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/computer/drivers"
	"github.com/lamp-agent/lampos/computer/guestd"
	"github.com/lamp-agent/lampos/computer/lifecycle"
	"github.com/lamp-agent/lampos/computer/scheduler"
	"github.com/lamp-agent/lampos/computer/security"
	"github.com/lamp-agent/lampos/computer/snapshot"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

type observedWorkerPrep struct {
	testEndpoint
	calls atomic.Int64
}

func (p *observedWorkerPrep) PrepareWorker(context.Context, string, string) error {
	p.calls.Add(1)
	return nil
}

func TestPrepareWorkerBindsReservedSecurityAtAdmission(t *testing.T) {
	actual := security.Default()
	actual.MemoryMB = 512
	w := drivers.Spec{Owner: api.Scope{TenantID: "lamp-internal-pool", UserID: "node"}, NodeID: "node", SandboxID: "worker-slot", Generation: 1, Fence: 1, Security: actual}
	prep := &observedWorkerPrep{testEndpoint: testEndpoint{personal: w, worker: w}}
	server := httptest.NewServer(handler(prep, "fixture"))
	defer server.Close()
	for _, expected := range []security.SandboxSecuritySpec{security.Default(), actual} {
		client, err := NewRemote(map[string]string{"node": server.URL}, nil, "fixture", expected)
		if err != nil {
			t.Fatal(err)
		}
		err = client.PrepareWorker(t.Context(), "node", "slot")
		client.Close()
		if expected != actual && !errors.Is(err, api.ErrConflict) || expected == actual && err != nil {
			t.Fatal(err)
		}
	}
	if prep.calls.Load() != 1 {
		t.Fatalf("prepared %d workers", prep.calls.Load())
	}
}

type testEndpoint struct {
	lifecycle.Nodes
	scheduler.WarmWorkers
	personal, worker drivers.Spec
	dial             func(context.Context) (net.Conn, error)
	token            string
}

func (n testEndpoint) NodeID() string { return n.personal.NodeID }
func (n testEndpoint) EnsureSkillBundle(ctx context.Context, s drivers.Spec, digest string) error {
	_, err := n.Token(ctx, s)
	return err
}
func (n testEndpoint) Token(_ context.Context, s drivers.Spec) (string, error) {
	if s != n.personal && s != n.worker {
		return "", api.ErrForbidden
	}
	return n.token, nil
}
func (n testEndpoint) DialGuest(ctx context.Context, s drivers.Spec) (net.Conn, error) {
	if _, err := n.Token(ctx, s); err != nil {
		return nil, err
	}
	return n.dial(ctx)
}
func (n testEndpoint) WorkerSpec(id string) (drivers.Spec, error) {
	if "worker-"+id != n.worker.SandboxID {
		return drivers.Spec{}, api.ErrForbidden
	}
	return n.worker, nil
}
func (n testEndpoint) Boot(ctx context.Context, s drivers.Spec, ref *snapshot.Ref) error {
	if ref != nil {
		return api.ErrInvalid
	}
	_, err := n.Token(ctx, s)
	return err
}
func (n testEndpoint) PrepareWorker(_ context.Context, node, id string) error {
	if node != n.NodeID() {
		return api.ErrInvalid
	}
	_, err := n.WorkerSpec(id)
	return err
}

func identities(t *testing.T) (*x509.CertPool, func(string) tls.Certificate, tls.Certificate) {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	der, err := x509.CreateCertificate(rand.Reader, template, template, pub, key)
	if err != nil {
		t.Fatal(err)
	}
	ca, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(ca)
	issue := func(role string) tls.Certificate {
		t.Helper()
		pub, k, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		uri, err := url.Parse("lamp://cluster/" + role)
		if err != nil {
			t.Fatal(err)
		}
		leaf := &x509.Certificate{SerialNumber: new(big.Int).SetBytes(pub[:12]), NotBefore: template.NotBefore, NotAfter: template.NotAfter, KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}, IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}, URIs: []*url.URL{uri}}
		d, err := x509.CreateCertificate(rand.Reader, leaf, ca, pub, key)
		if err != nil {
			t.Fatal(err)
		}
		return tls.Certificate{Certificate: [][]byte{d, der}, PrivateKey: k}
	}
	return pool, issue, issue("controller")
}

func TestRemoteNodeMTLSAndInstanceTunnel(t *testing.T) {
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "")
	p, err := telemetry.Init(t.Context(), "node-test", telemetry.Config{Exporter: "memory"})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Shutdown(context.Background())
	ctx, root := telemetry.Start(t.Context(), "controller")
	defer root.End()
	spec := drivers.Spec{Owner: api.Scope{TenantID: "tenant", UserID: "alice"}, SandboxID: "desktop", NodeID: "node-1", Generation: 1, Fence: 2, Security: security.Default()}
	cfg := guestd.Config{InstanceID: spec.InstanceID(), Workspace: filepath.Join(t.TempDir(), "workspace"), StateDir: filepath.Join(t.TempDir(), "state"), Token: strings.Repeat("s", 40)}
	g, err := guestd.New(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go g.Serve(ln)
	defer g.Close()
	n := testEndpoint{personal: spec, worker: spec, token: cfg.Token, dial: func(ctx context.Context) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", ln.Addr().String())
	}}
	n.worker.Owner = api.Scope{TenantID: "lamp-internal-pool", UserID: spec.NodeID}
	n.worker.SandboxID = "worker-ab"
	cas, issue, controller := identities(t)
	h := httptest.NewUnstartedServer(handler(n, ""))
	h.TLS = &tls.Config{Certificates: []tls.Certificate{issue("node/node-1")}, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: cas}
	h.StartTLS()
	defer h.Close()
	client := func(cert tls.Certificate) *http.Client {
		return &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: cas, Certificates: []tls.Certificate{cert}}}}
	}
	open := func(id string, cert tls.Certificate) *Remote {
		t.Helper()
		r, err := NewRemote(map[string]string{id: h.URL}, client(cert), "")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(r.Close)
		return r
	}
	r := open(spec.NodeID, controller)
	digest := skillbundle.Digest([]byte("signed archive"))
	if err := r.EnsureSkillBundle(ctx, spec, digest); err != nil {
		t.Fatal(err)
	}
	if err := r.EnsureWorkerSkillBundle(ctx, scheduler.Worker{ID: "ab", NodeID: spec.NodeID}, digest); err != nil {
		t.Fatal(err)
	}
	if err := r.EnsureSkillBundle(ctx, n.worker, digest); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("worker bypassed reserved-worker route", err)
	}
	if err := open(spec.NodeID, issue("node/untrusted")).EnsureSkillBundle(ctx, spec, digest); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("non-controller installed a skill", err)
	}
	other := spec
	other.Fence++
	if err := r.EnsureSkillBundle(ctx, other, digest); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("wrong fence", err)
	}
	if err = r.Boot(ctx, spec, nil); err != nil {
		t.Fatal(err)
	}
	c, err := r.Guest(ctx, spec)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err = c.WriteFile(ctx, "state.txt", strings.NewReader("logged-in guest")); err != nil {
		t.Fatal(err)
	}
	// A second run reuses the same WebSocket but sends a new h2 trace header.
	readCtx, read := telemetry.Start(t.Context(), "independent-read")
	defer read.End()
	body, err := c.ReadFile(readCtx, "state.txt")
	if err != nil {
		t.Fatal(err)
	}
	defer body.Close()
	data, err := io.ReadAll(body)
	if err != nil || string(data) != "logged-in guest" {
		t.Fatal(err)
	}
	var nodeRequest, guestWrite, guestRead bool
	for _, span := range p.Recorder.Ended() {
		if !span.Parent().IsRemote() {
			continue
		}
		parent := span.Parent().SpanID()
		switch span.Name() {
		case "node.rpc":
			nodeRequest = nodeRequest || parent == root.SpanContext().SpanID()
		case "guestd.rpc":
			guestWrite = guestWrite || parent == root.SpanContext().SpanID()
			guestRead = guestRead || parent == read.SpanContext().SpanID()
		}
	}
	if !nodeRequest || !guestWrite || !guestRead {
		t.Fatalf("missing trace parents through mTLS and h2 tunnel: node=%v write=%v read=%v", nodeRequest, guestWrite, guestRead)
	}
	if err = r.PrepareWorker(ctx, spec.NodeID, "ab"); err != nil {
		t.Fatal(err)
	}
	wc, err := r.WorkerGuest(ctx, scheduler.Worker{ID: "ab", NodeID: spec.NodeID})
	if err != nil {
		t.Fatal(err)
	}
	// This fixture deliberately dials the personal guest for a worker. The
	// independent instance header still prevents a cross-lane read.
	if err = wc.Health(ctx); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("worker crossed placement", err)
	}
	wc.Close()
	wrong := spec
	wrong.Owner.UserID = "other"
	if _, err = r.Guest(ctx, wrong); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("other owner", err)
	}
	if err = open(spec.NodeID, issue("node/other")).Boot(ctx, spec, nil); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("wrong controller role", err)
	}
	wrong = spec
	wrong.NodeID = "other"
	if err = open("other", controller).Boot(ctx, wrong, nil); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("wrong server role", err)
	}
}

func TestRemoteDevAuthenticationIsLocal(t *testing.T) {
	for _, origin := range []string{"http://node.example:1234", "https://127.0.0.1:1234", "http://localhost:1234/path"} {
		if _, err := NewRemote(map[string]string{"node": origin}, nil, "fixture"); err == nil {
			t.Fatal(origin)
		}
	}
	s := drivers.Spec{Owner: api.Scope{TenantID: "a", UserID: "b"}, NodeID: "n", SandboxID: "s", Generation: 1, Fence: 1, Security: security.Default()}
	server := httptest.NewServer(handler(testEndpoint{personal: s}, "secret"))
	defer server.Close()
	for _, key := range []string{"wrong", "secret"} {
		remote, err := NewRemote(map[string]string{s.NodeID: server.URL}, nil, key)
		if err != nil {
			t.Fatal(err)
		}
		err = remote.Boot(t.Context(), s, nil)
		remote.Close()
		if (key == "secret") != (err == nil) {
			t.Fatal(key, err)
		}
	}
}

package outbox

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
)

const pushTestURL = "https://93.184.216.34/events"

// Exercise TLS verification and the production destination checks without
// contacting an external host or relaxing the policy for test loopback.
func pushReceiver(t *testing.T, handler http.Handler) SafeHTTPClient {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	cert := &x509.Certificate{SerialNumber: big.NewInt(1), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IPAddresses: []net.IP{net.ParseIP("93.184.216.34")}, DNSNames: []string{"push.example.org"}, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, pub, priv)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewUnstartedServer(handler)
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: priv}}, MinVersion: tls.VersionTLS12}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	roots := x509.NewCertPool()
	roots.AddCert(srv.Certificate())
	return SafeHTTPClient{roots: roots, dial: func(ctx context.Context, network, address string) (net.Conn, error) {
		if network != "tcp" || address != "93.184.216.34:443" {
			t.Errorf("unvalidated callback dial %q", address)
			return nil, api.ErrForbidden
		}
		return (&net.Dialer{}).DialContext(ctx, "tcp", srv.Listener.Addr().String())
	}}
}

func TestPushRegistrationAndEachDialCheckEveryAddress(t *testing.T) {
	var requests, lookups atomic.Int32
	c := pushReceiver(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.Host != "push.example.org" || r.TLS.ServerName != "push.example.org" {
			t.Error("lost TLS or Host binding")
		}
		http.Redirect(w, r, "http://127.0.0.1/private", http.StatusTemporaryRedirect)
	}))
	for _, raw := range []string{"http://127.0.0.1:8080/hook", "http://169.254.169.254/callback", "https://127.0.0.1/hook", "https://10.8.0.9/", "https://[::ffff:192.168.0.1]/",
		"https://[::1]/", "https://[fe80::1%25eth0]/", "https://100.64.0.1/", "https://168.63.129.16/", "https://localhost/x", "https://example.org:0/",
		"https://name:pw@example.org/", "https://example.org/?key=hidden", "https://example.org/#hidden", "https://example.org:65536/"} {
		if c.Validate(t.Context(), raw) == nil {
			t.Error("accepted unsafe endpoint")
		}
	}
	ip := netip.MustParseAddr("93.184.216.34")
	c.interfaces = func() ([]net.Addr, error) {
		return []net.Addr{&net.IPNet{IP: net.IP(ip.AsSlice()), Mask: net.CIDRMask(24, 32)}}, nil
	}
	if c.Validate(t.Context(), pushTestURL) == nil {
		t.Fatal("accepted assigned host IP")
	}
	c.interfaces = func() ([]net.Addr, error) { return nil, nil }
	c.lookup = func(_ context.Context, network, host string) ([]netip.Addr, error) {
		if network != "ip" || host != "push.example.org." {
			t.Error("unexpected lookup")
		}
		if lookups.Add(1) == 2 {
			return []netip.Addr{ip, netip.MustParseAddr("169.254.169.254")}, nil
		}
		return []netip.Addr{ip}, nil
	}
	const endpoint = "https://push.example.org/events"
	if err := c.Validate(t.Context(), endpoint); err != nil {
		t.Fatal(err)
	}
	post := func() (*http.Response, error) {
		req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, endpoint, nil)
		return c.Do(req)
	}
	if _, err := post(); !errors.Is(err, api.ErrForbidden) || requests.Load() != 0 {
		t.Fatal("dialed after DNS changed", err)
	}
	resp, err := post()
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 307 || requests.Load() != 1 || lookups.Load() != 3 {
		t.Fatal("redirect followed or unexpected DNS retry")
	}
}

func TestPushDialEndsWithDelivery(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	c := SafeHTTPClient{
		interfaces: func() ([]net.Addr, error) { return nil, nil },
		dial: func(dialCtx context.Context, _, _ string) (net.Conn, error) {
			cancel()
			<-dialCtx.Done()
			done <- dialCtx.Err()
			return nil, dialCtx.Err()
		},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, pushTestURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Do(req); !errors.Is(err, context.Canceled) {
		t.Fatal("delivery did not observe cancellation", err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal("dial outlived delivery", err)
		}
	case <-time.After(time.Second):
		t.Fatal("dial outlived delivery")
	}
}

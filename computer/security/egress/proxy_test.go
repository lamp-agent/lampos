package egress

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/time/rate"
)

const testHost = "office.example.org"

var testPublic = netip.MustParseAddr("93.184.216.34")

func TestAggregateEgressBudgetAndCancellation(t *testing.T) {
	p, _, _ := testProxy(t)
	const burst = 16 << 10
	p.outbound = rate.NewLimiter(1000, burst)
	p.connect = func(context.Context, string, string) (net.Conn, error) {
		client, server := net.Pipe()
		t.Cleanup(func() { server.Close() })
		go func() { _, _ = io.Copy(io.Discard, server) }()
		return client, nil
	}
	connect := func() net.Conn {
		conn, err := p.connectAddress(t.Context(), "unused", nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		return conn
	}
	first, second := connect(), connect()
	chunk := make([]byte, burst)
	if n, err := first.Write(chunk); n != burst || err != nil {
		t.Fatal("initial burst", n, err)
	}
	done := make(chan error, 1)
	go func() { _, err := second.Write(chunk); done <- err }()
	select {
	case <-time.After(40 * time.Millisecond):
	case err := <-done:
		t.Fatalf("second stream escaped instance bandwidth budget: %v", err)
	}
	p.Close()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("write after close: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("closing the proxy did not interrupt the bandwidth wait")
	}
}

func testProxy(t *testing.T) (*Proxy, *httptest.Server, *http.Client) {
	t.Helper()
	p, err := New([]string{"http://" + testHost, "https://" + testHost})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	s := httptest.NewServer(p)
	t.Cleanup(s.Close)
	u, _ := url.Parse(s.URL)
	trust := x509.NewCertPool()
	if !trust.AppendCertsFromPEM(p.TrustPEM()) {
		t.Fatal("missing public identity")
	}
	client := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{Proxy: http.ProxyURL(u),
		TLSClientConfig: &tls.Config{RootCAs: trust, MinVersion: tls.VersionTLS12}, DisableKeepAlives: true}}
	t.Cleanup(client.CloseIdleConnections)
	return p, s, client
}

func TestExactServiceOrigins(t *testing.T) {
	for _, url := range []string{"", "office.example.org", "https://*.example.org", "https://127.0.0.1", "http://[::ffff:10.0.0.1]", "http://0177.0.0.1", "https://bad.local", "https://one..org", "https://office.example.org:25", "https://user@office.example.org", "https://office.example.org/anything", "https://office.example.org?", "https://office.example.org#", "ftp://office.example.org"} {
		if _, err := New([]string{url}); err == nil {
			t.Errorf("invalid configured origin %q accepted", url)
		}
	}
	p, _, _ := testProxy(t)
	block, _ := pem.Decode(p.TrustPEM())
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil || cert.IsCA || cert.KeyUsage&x509.KeyUsageCertSign != 0 || len(cert.DNSNames) != 1 || cert.DNSNames[0] != testHost {
		t.Fatal("unexpected proxy certificate", cert, err)
	}
	for _, s := range []string{"http://unlisted.example.org", "https://office.example.org:80", "http://office.example.org:443"} {
		r := httptest.NewRequest("GET", s, nil)
		w := httptest.NewRecorder()
		p.ServeHTTP(w, r)
		if w.Code != http.StatusForbidden {
			t.Fatal(s, w.Code)
		}
	}
}

func TestPinnedHTTPAndHTTPSRequestsAndRedirects(t *testing.T) {
	p, server, client := testProxy(t)
	var n atomic.Int32
	serve := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n.Add(1)
		if r.Host != testHost || r.Header.Get("Proxy-Authorization") != "" || r.Header.Get("X-Forwarded-Host") != "" {
			t.Error("forwarded incorrect authority or proxy credentials", r.Host)
		}
		switch r.URL.Path {
		case "/allowed":
			http.Redirect(w, r, "/ok", 302)
		case "/denied":
			http.Redirect(w, r, "https://other.example.org/", 302)
		case "/private":
			http.Redirect(w, r, "http://169.254.169.254/", 302)
		case "/ok":
			io.WriteString(w, "office document")
		default:
			http.NotFound(w, r)
		}
	})
	httpSite := httptest.NewServer(serve)
	defer httpSite.Close()
	remoteCert, anchor, err := certificate([]string{testHost})
	if err != nil {
		t.Fatal(err)
	}
	httpsSite := httptest.NewUnstartedServer(serve)
	httpsSite.TLS = &tls.Config{Certificates: []tls.Certificate{remoteCert}}
	httpsSite.StartTLS()
	defer httpsSite.Close()
	p.transport.TLSClientConfig.RootCAs = x509.NewCertPool()
	p.transport.TLSClientConfig.RootCAs.AppendCertsFromPEM(anchor)
	var queries, dials atomic.Int32
	p.lookup = func(_ context.Context, network, name string) ([]netip.Addr, error) {
		if network != "ip" || name != testHost+"." {
			t.Errorf("unexpected DNS query %q %q", network, name)
		}
		queries.Add(1)
		return []netip.Addr{testPublic}, nil
	}
	p.connect = func(ctx context.Context, network, addr string) (net.Conn, error) {
		dials.Add(1)
		host, port, err := net.SplitHostPort(addr)
		if err != nil || host != testPublic.String() {
			t.Errorf("unapproved dial %q", addr)
			return nil, errDenied
		}
		to := httpSite.Listener.Addr().String()
		if port == "443" {
			to = httpsSite.Listener.Addr().String()
		}
		return (&net.Dialer{}).DialContext(ctx, network, to)
	}
	for _, scheme := range []string{"http", "https"} {
		for _, path := range []string{"/allowed", "/denied", "/private"} {
			r, _ := http.NewRequest("GET", scheme+"://"+testHost+path, nil)
			r.Header.Set("Proxy-Authorization", "synthetic")
			r.Header.Set("X-Forwarded-Host", "unlisted.example.org")
			resp, err := client.Do(r)
			if err != nil {
				t.Fatal(err)
			}
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if path == "/allowed" {
				if resp.StatusCode != 200 || string(body) != "office document" {
					t.Fatal(scheme, resp.StatusCode, string(body))
				}
			} else if resp.StatusCode != 403 {
				t.Fatal(scheme, path, resp.StatusCode)
			}
		}
	}
	if n.Load() != 8 || queries.Load() != 8 || dials.Load() != 8 {
		t.Fatalf("requests=%d DNS=%d dials=%d", n.Load(), queries.Load(), dials.Load())
	}
	t.Run("curl trusts only scoped leaf", func(t *testing.T) {
		curl, err := exec.LookPath("curl")
		if err != nil {
			t.Skip("curl unavailable")
		}
		bundle := filepath.Join(t.TempDir(), "egress-roots.pem")
		if err := os.WriteFile(bundle, p.TrustPEM(), 0600); err != nil {
			t.Fatal(err)
		}
		out, err := exec.CommandContext(t.Context(), curl, "-q", "--silent", "--show-error", "--fail", "--max-time", "5",
			"--noproxy", "", "--proxy", server.URL, "--cacert", bundle, "https://"+testHost+"/ok").CombinedOutput()
		if err != nil || string(out) != "office document" {
			t.Fatalf("curl did not verify the scoped TLS peer: %v %s", err, out)
		}
	})
}

func TestPrivateAndMixedDNSNeverDial(t *testing.T) {
	p, _, client := testProxy(t)
	p.connect = func(context.Context, string, string) (net.Conn, error) {
		t.Error("private answer reached dialer")
		return nil, errDenied
	}
	var private atomic.Value
	p.lookup = func(context.Context, string, string) ([]netip.Addr, error) {
		return []netip.Addr{testPublic, private.Load().(netip.Addr)}, nil
	}
	for _, ip := range []string{"127.0.0.1", "10.2.0.1", "169.254.169.254", "172.16.0.1", "192.168.1.1", "::ffff:169.254.169.254", "fc00::1", "2002:a00::1", "3fff::1"} {
		private.Store(netip.MustParseAddr(ip))
		res, err := client.Get("https://" + testHost + "/")
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != 403 {
			t.Fatal(ip, res.StatusCode)
		}
	}
}

func TestAuthenticatesUpstreamBeforeForwarding(t *testing.T) {
	p, _, client := testProxy(t)
	remoteCert, anchor, err := certificate([]string{"other.example.org"})
	if err != nil {
		t.Fatal(err)
	}
	var requests atomic.Int32
	upstream := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
	}))
	upstream.TLS = &tls.Config{Certificates: []tls.Certificate{remoteCert}}
	upstream.StartTLS()
	defer upstream.Close()
	p.transport.TLSClientConfig.RootCAs = x509.NewCertPool()
	p.transport.TLSClientConfig.RootCAs.AppendCertsFromPEM(anchor)
	p.lookup = func(context.Context, string, string) ([]netip.Addr, error) { return []netip.Addr{testPublic}, nil }
	p.connect = func(ctx context.Context, network, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, upstream.Listener.Addr().String())
	}
	response, err := client.Get("https://" + testHost + "/")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusBadGateway || requests.Load() != 0 {
		t.Fatalf("unverified upstream received a request: status=%d, requests=%d", response.StatusCode, requests.Load())
	}
}

func TestSelectsVerifiedTLSAddressBeforePosting(t *testing.T) {
	p, _, client := testProxy(t)
	const payload = "one synthetic office update"
	var posts atomic.Int32
	remoteCert, anchor, err := certificate([]string{testHost})
	if err != nil {
		t.Fatal(err)
	}
	upstream := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil || r.Method != http.MethodPost || string(body) != payload || r.TLS.ServerName != testHost {
			t.Error("incorrect request or upstream TLS identity")
		}
		posts.Add(1)
		// An application error is final once the request has been delivered.
		w.WriteHeader(http.StatusConflict)
	}))
	upstream.TLS = &tls.Config{Certificates: []tls.Certificate{remoteCert}}
	upstream.StartTLS()
	defer upstream.Close()
	p.transport.TLSClientConfig.RootCAs = x509.NewCertPool()
	p.transport.TLSClientConfig.RootCAs.AppendCertsFromPEM(anchor)
	p.transport.TLSHandshakeTimeout = 250 * time.Millisecond
	var lookups, dials atomic.Int32
	addresses := []netip.Addr{netip.MustParseAddr("93.184.216.33"), testPublic, netip.MustParseAddr("93.184.216.35")}
	p.lookup = func(context.Context, string, string) ([]netip.Addr, error) {
		lookups.Add(1)
		return addresses, nil
	}
	stalledClosed := make(chan struct{})
	p.connect = func(ctx context.Context, network, dest string) (net.Conn, error) {
		dials.Add(1)
		switch dest {
		case net.JoinHostPort(addresses[0].String(), "443"):
			// Accept the ClientHello without completing a handshake.
			front, backend := net.Pipe()
			go func() {
				defer close(stalledClosed)
				defer backend.Close()
				io.Copy(io.Discard, backend)
			}()
			return front, nil
		case net.JoinHostPort(addresses[1].String(), "443"):
			return (&net.Dialer{}).DialContext(ctx, network, upstream.Listener.Addr().String())
		default:
			t.Error("unexpected additional destination after POST", dest)
			return nil, errDenied
		}
	}
	response, err := client.Post("https://"+testHost+"/document", "text/plain", strings.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusConflict || lookups.Load() != 1 || dials.Load() != 2 || posts.Load() != 1 {
		t.Fatalf("status=%d DNS lookups=%d attempted addresses=%d posts=%d", response.StatusCode, lookups.Load(), dials.Load(), posts.Load())
	}
	select {
	case <-stalledClosed:
	case <-time.After(time.Second):
		t.Fatal("failed TLS connection was left open")
	}
}

func TestTLSBindsOuterAndInnerAuthority(t *testing.T) {
	p, s, _ := testProxy(t)
	var attempts atomic.Int32
	p.lookup = func(context.Context, string, string) ([]netip.Addr, error) { attempts.Add(1); return nil, errDenied }
	trust := x509.NewCertPool()
	trust.AppendCertsFromPEM(p.TrustPEM())
	connect := func(sni string) *tls.Conn {
		t.Helper()
		c, err := net.DialTimeout("tcp", s.Listener.Addr().String(), 3*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		c.SetDeadline(time.Now().Add(4 * time.Second))
		io.WriteString(c, "CONNECT "+testHost+":443 HTTP/1.1\r\nHost: "+testHost+":443\r\n\r\n")
		br := bufio.NewReader(c)
		res, err := http.ReadResponse(br, &http.Request{Method: "CONNECT"})
		if err != nil || res.StatusCode != 200 {
			t.Fatal(res, err)
		}
		return tls.Client(&bufferedConn{Conn: c, reader: br}, &tls.Config{ServerName: sni, RootCAs: trust})
	}
	bad := connect("unlisted.example.org")
	if err := bad.Handshake(); err == nil {
		t.Fatal("accepted mismatched TLS server name")
	}
	bad.Close()
	good := connect(testHost)
	if err := good.Handshake(); err != nil {
		t.Fatal(err)
	}
	io.WriteString(good, "GET / HTTP/1.1\r\nHost: unlisted.example.org\r\nConnection: close\r\n\r\n")
	response, err := http.ReadResponse(bufio.NewReader(good), &http.Request{Method: "GET"})
	if err != nil || response.StatusCode != 403 {
		t.Fatal(response, err)
	}
	response.Body.Close()
	good.Close()
	if attempts.Load() != 0 {
		t.Fatal("rejected authority reached DNS")
	}
}

func TestPublicExampleRead(t *testing.T) {
	if os.Getenv("LAMP_TEST_PUBLIC_EGRESS") != "1" {
		t.Skip("enable only on hosts with direct public egress")
	}
	p, err := New([]string{"https://example.com"})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	server := httptest.NewServer(p)
	defer server.Close()
	proxyURL, _ := url.Parse(server.URL)
	trust := x509.NewCertPool()
	trust.AppendCertsFromPEM(p.TrustPEM())
	client := &http.Client{Timeout: 20 * time.Second, Transport: &http.Transport{Proxy: http.ProxyURL(proxyURL), TLSClientConfig: &tls.Config{RootCAs: trust}}}
	defer client.CloseIdleConnections()
	res, err := client.Get("https://example.com/")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, err := io.ReadAll(io.LimitReader(res.Body, 8192))
	if err != nil || res.StatusCode != 200 || !strings.Contains(string(body), "Example Domain") {
		t.Fatal(res.StatusCode, err)
	}
}

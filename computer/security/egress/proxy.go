package egress

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/computer/security"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"golang.org/x/time/rate"
)

// Proxy is immutable after construction. Serve it only on an authenticated
// instance's private transport. Close releases upstream and client connections.
type Proxy struct {
	allowed   map[origin]bool
	rules     security.EgressRules
	lookup    func(context.Context, string, string) ([]netip.Addr, error)
	connect   func(context.Context, string, string) (net.Conn, error)
	transport *http.Transport
	cert      tls.Certificate
	trust     []byte
	ctx       context.Context
	cancel    context.CancelFunc
	slots     chan struct{}
	outbound  *rate.Limiter
}

func New(origins []string) (*Proxy, error) {
	s := security.Default()
	s.EgressMode = security.EgressFiltered
	return newProxy(origins, s, nil)
}

// NewWithPolicy enforces the provisioned envelope on upstream connections.
// A Firecracker guard can retain its scoped TLS endpoint across warm boots.
func NewWithPolicy(origins []string, raw []byte, identity ...EndpointFile) (*Proxy, error) {
	var s security.SandboxSecuritySpec
	if len(raw) > 1<<20 || json.Unmarshal(raw, &s) != nil || s.EgressMode != security.EgressFiltered || s.Validate() != nil {
		return nil, errors.New("invalid relay resource envelope")
	}
	if len(identity) > 1 {
		return nil, errors.New("only one proxy endpoint identity may be configured")
	}
	return newProxy(origins, s, identity)
}

func newProxy(origins []string, profile security.SandboxSecuritySpec, identity []EndpointFile) (*Proxy, error) {
	if err := ValidateOrigins(origins); err != nil {
		return nil, err
	}
	p := &Proxy{allowed: map[origin]bool{}, lookup: net.DefaultResolver.LookupNetIP, connect: (&net.Dialer{Timeout: 8 * time.Second}).DialContext, slots: make(chan struct{}, 64)}
	rules, err := profile.EgressRules()
	if err != nil {
		return nil, err
	}
	p.rules = rules
	// One budget covers every upstream connection on this instance. The
	// kernel shaper on a Docker guard additionally accounts for packet overhead.
	p.outbound = rate.NewLimiter(rate.Limit(profile.MaxEgressBps)/8, 16<<10)
	var names []string
	for _, s := range origins {
		o, _ := configuredOrigin(s)
		p.allowed[o] = !profile.BlockedEgressPorts.Contains(o.port())
		if p.allowed[o] && o.scheme == "https" {
			names = append(names, o.host)
		}
	}
	if len(names) > 0 {
		var err error
		slices.Sort(names)
		if len(identity) == 0 {
			p.cert, p.trust, err = certificate(names)
		} else {
			p.cert, p.trust, err = identity[0].certificate(names)
		}
		if err != nil {
			return nil, err
		}
	}
	p.ctx, p.cancel = context.WithCancel(context.Background())
	p.transport = &http.Transport{DialContext: p.dial, DialTLSContext: p.dial, Proxy: nil, DisableKeepAlives: true, DisableCompression: true,
		TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, NextProtos: []string{"http/1.1"}}, TLSHandshakeTimeout: 4 * time.Second,
		ResponseHeaderTimeout: 30 * time.Second, MaxResponseHeaderBytes: 64 << 10, ExpectContinueTimeout: time.Second}
	return p, nil
}

// TrustPEM returns a public, non-CA certificate restricted to the explicitly
// approved HTTPS names. The private key and system trust roots stay on the proxy.
func (p *Proxy) TrustPEM() []byte { return slices.Clone(p.trust) }
func (p *Proxy) Close()           { p.cancel(); p.transport.CloseIdleConnections() }

func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if p.ctx.Err() != nil {
		http.Error(w, "proxy closed", http.StatusServiceUnavailable)
		return
	}
	select {
	case p.slots <- struct{}{}:
		defer func() { <-p.slots }()
	default:
		http.Error(w, "proxy busy", http.StatusTooManyRequests)
		return
	}
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	stop := context.AfterFunc(p.ctx, cancel)
	defer stop()
	r = r.WithContext(ctx)
	if r.Method == http.MethodConnect {
		p.tunnel(w, r)
		return
	}
	if !r.URL.IsAbs() || r.URL.Opaque != "" || r.URL.User != nil || r.URL.Fragment != "" {
		deny(w)
		return
	}
	o, err := parseAuthority(r.URL.Scheme, r.URL.Host)
	if err != nil || !p.allowed[o] {
		telemetry.AuditSSRFBlock(r.Context(), "egress")
		deny(w)
		return
	}
	host, err := parseAuthority(o.scheme, r.Host)
	if err != nil || host != o {
		telemetry.AuditSSRFBlock(r.Context(), "egress")
		deny(w)
		return
	}
	p.forward(w, r, o)
}

func deny(w http.ResponseWriter) { http.Error(w, "service origin denied", http.StatusForbidden) }
func stripHop(h http.Header) {
	for _, list := range h.Values("Connection") {
		for _, s := range strings.Split(list, ",") {
			h.Del(strings.TrimSpace(s))
		}
	}
	for _, s := range []string{"Connection", "Proxy-Connection", "Keep-Alive", "Proxy-Authenticate", "Proxy-Authorization", "Te", "Trailer", "Transfer-Encoding", "Upgrade", "Alt-Svc", "Forwarded", "X-Forwarded-For", "X-Forwarded-Host", "X-Forwarded-Proto", "X-Original-URL", "X-Rewrite-URL"} {
		h.Del(s)
	}
}

func (p *Proxy) forward(w http.ResponseWriter, r *http.Request, o origin) {
	switch r.Method {
	case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete, http.MethodOptions:
	default:
		deny(w)
		return
	}
	if r.Header.Get("Upgrade") != "" {
		deny(w)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Minute)
	defer cancel()
	up := r.Clone(ctx)
	u := *r.URL
	u.Scheme = o.scheme
	u.Host = o.host
	up.URL, up.Host, up.RequestURI = &u, o.host, ""
	up.Close = true
	up.Trailer = nil
	stripHop(up.Header)
	resp, err := p.transport.RoundTrip(up)
	if err != nil {
		if errors.Is(err, errDenied) {
			telemetry.AuditSSRFBlock(r.Context(), "egress")
			deny(w)
		} else {
			http.Error(w, "approved service unavailable", http.StatusBadGateway)
		}
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 {
		deny(w)
		return
	}
	if resp.StatusCode >= 300 && resp.StatusCode < 400 && len(resp.Header.Values("Location")) > 0 {
		fields := resp.Header.Values("Location")
		to, err := url.Parse(fields[0])
		if len(fields) != 1 || err != nil || to.Opaque != "" || to.User != nil {
			deny(w)
			return
		}
		dest := u.ResolveReference(to)
		next, err := parseAuthority(dest.Scheme, dest.Host)
		if err != nil || !p.allowed[next] {
			telemetry.AuditSSRFBlock(r.Context(), "egress")
			deny(w)
			return
		}
	}
	stripHop(resp.Header)
	for k, values := range resp.Header {
		for _, v := range values {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	if r.Method != http.MethodHead {
		_, _ = io.Copy(w, resp.Body)
	}
}

// A CONNECT session terminates at a scoped TLS endpoint and serves HTTP/1.1.
// Both the TLS server name and each decrypted request's authority must match
// the declared origin, including when the service shares an IP with other hosts.
func (p *Proxy) tunnel(w http.ResponseWriter, r *http.Request) {
	if r.ProtoMajor != 1 || !strings.HasSuffix(r.RequestURI, ":443") {
		deny(w)
		return
	}
	o, err := parseAuthority("https", r.RequestURI)
	host, herr := parseAuthority("https", r.Host)
	if err != nil || herr != nil || host != o || !p.allowed[o] {
		telemetry.AuditSSRFBlock(r.Context(), "egress")
		deny(w)
		return
	}
	h, ok := w.(http.Hijacker)
	if !ok {
		http.Error(w, "unsupported proxy transport", http.StatusHTTPVersionNotSupported)
		return
	}
	raw, buffer, err := h.Hijack()
	if err != nil {
		return
	}
	defer raw.Close()
	stop := context.AfterFunc(r.Context(), func() { raw.Close() })
	defer stop()
	_ = raw.SetDeadline(time.Now().Add(10 * time.Second))
	if _, err = fmt.Fprint(buffer, "HTTP/1.1 200 Connection Established\r\n\r\n"); err != nil || buffer.Flush() != nil {
		return
	}
	config := &tls.Config{MinVersion: tls.VersionTLS12, SessionTicketsDisabled: true, NextProtos: []string{"http/1.1"}, GetCertificate: func(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
		if !strings.EqualFold(hello.ServerName, o.host) {
			return nil, errDenied
		}
		return &p.cert, nil
	}}
	down := tls.Server(&bufferedConn{Conn: raw, reader: buffer.Reader}, config)
	if err = down.HandshakeContext(r.Context()); err != nil {
		return
	}
	_ = raw.SetDeadline(time.Time{})
	l := newOneConn(down)
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		host, err := parseAuthority(o.scheme, req.Host)
		if err != nil || host != o || req.URL.IsAbs() || req.URL.Opaque != "" || req.URL.Host != "" || !strings.HasPrefix(req.RequestURI, "/") {
			deny(w)
			return
		}
		p.forward(w, req, o)
	}), ReadHeaderTimeout: 10 * time.Second, ReadTimeout: 2 * time.Minute, WriteTimeout: 2 * time.Minute, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 64 << 10,
		BaseContext: func(net.Listener) context.Context { return r.Context() }, ErrorLog: log.New(io.Discard, "", 0)}
	_ = server.Serve(l)
}

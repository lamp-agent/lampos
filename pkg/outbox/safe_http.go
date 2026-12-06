package outbox

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/netpolicy"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

// SafeHTTPClient is dedicated to caller-supplied push URLs. Never reuse a
// deployment webhook client, ambient proxy, redirect or pooled connection.
// The zero value uses system DNS, interfaces and TLS trust.
type SafeHTTPClient struct {
	lookup     func(context.Context, string, string) ([]netip.Addr, error)
	interfaces func() ([]net.Addr, error)
	dial       func(context.Context, string, string) (net.Conn, error)
	roots      *x509.CertPool
}

func pushURL(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || len(raw) > 2048 || !strings.HasPrefix(raw, "https://") || u.Scheme != "https" || u.Hostname() == "" ||
		u.User != nil || u.Opaque != "" || strings.ContainsAny(raw, "?#\\\x00\r\n\t ") || strings.Contains(u.Host, "%") || strings.HasSuffix(u.Host, ":") {
		return nil, api.ErrInvalid
	}
	if port := u.Port(); port != "" {
		n, e := strconv.Atoi(port)
		if e != nil || n < 1 || n > 65535 || strconv.Itoa(n) != port {
			return nil, api.ErrInvalid
		}
	}
	host := u.Hostname()
	if _, e := netip.ParseAddr(host); e != nil {
		if len(host) > 253 || !strings.Contains(host, ".") || strings.HasPrefix(u.Host, "[") {
			return nil, api.ErrInvalid
		}
		for _, part := range strings.Split(host, ".") {
			if len(part) == 0 || len(part) > 63 || part[0] == '-' || part[len(part)-1] == '-' {
				return nil, api.ErrInvalid
			}
			for _, r := range part {
				if r != '-' && !(r >= '0' && r <= '9') && !(r >= 'A' && r <= 'Z') && !(r >= 'a' && r <= 'z') {
					return nil, api.ErrInvalid
				}
			}
		}
	}
	return u, nil
}

func (c SafeHTTPClient) addresses(ctx context.Context, host string) ([]netip.Addr, error) {
	var addresses []netip.Addr
	if literal, e := netip.ParseAddr(host); e == nil {
		addresses = []netip.Addr{literal}
	} else {
		lookup := c.lookup
		if lookup == nil {
			lookup = net.DefaultResolver.LookupNetIP
		}
		var err error
		addresses, err = lookup(ctx, "ip", host+".")
		if err != nil || len(addresses) == 0 || len(addresses) > 64 {
			return nil, errors.New("push destination unresolved")
		}
	}
	local := c.interfaces
	if local == nil {
		local = net.InterfaceAddrs
	}
	ifaces, err := local()
	if err != nil {
		return nil, errors.New("push interface check unavailable")
	}
	assigned := make(map[netip.Addr]bool, len(ifaces))
	for _, addr := range ifaces {
		ip, err := netip.ParsePrefix(addr.String())
		if err != nil {
			return nil, api.ErrForbidden
		}
		assigned[ip.Addr().Unmap()] = true
	}
	for _, addr := range addresses {
		ip := addr.Unmap()
		if addr.Zone() != "" || !netpolicy.PublicAddress(ip) || ip == netip.MustParseAddr("168.63.129.16") || assigned[ip] {
			telemetry.AuditSSRFBlock(ctx, "push")
			return nil, api.ErrForbidden
		}
	}
	return addresses, nil
}

// Validate rejects unsafe destinations at registration. Delivery repeats
// validation immediately before dialing one of the checked literal addresses.
func (c SafeHTTPClient) Validate(ctx context.Context, raw string) error {
	u, err := pushURL(raw)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if _, err = c.addresses(ctx, u.Hostname()); err != nil {
		return api.ErrInvalid
	}
	return nil
}

func (c SafeHTTPClient) Do(req *http.Request) (*http.Response, error) {
	if req == nil || req.URL == nil || req.Method != http.MethodPost || req.Host != "" && req.Host != req.URL.Host {
		return nil, api.ErrInvalid
	}
	u, err := pushURL(req.URL.String())
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(req.Context(), 3*time.Second)
	ips, err := c.addresses(ctx, u.Hostname())
	cancel()
	if err != nil {
		return nil, err
	}
	port := u.Port()
	if port == "" {
		port = "443"
	}
	dial := c.dial
	if dial == nil {
		dial = (&net.Dialer{}).DialContext
	}
	tr := &http.Transport{
		DisableKeepAlives: true, DisableCompression: true, TLSHandshakeTimeout: 4 * time.Second,
		ResponseHeaderTimeout: 5 * time.Second, MaxResponseHeaderBytes: 32 << 10,
		TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: c.roots, ServerName: u.Hostname()},
		DialContext: func(_ context.Context, network, address string) (net.Conn, error) {
			if network != "tcp" || !strings.EqualFold(address, net.JoinHostPort(u.Hostname(), port)) {
				return nil, api.ErrForbidden
			}
			// Transport may detach a dial from request cancellation. This
			// single-use transport has one deadline across all candidate IPs.
			ctx, cancel := context.WithTimeout(req.Context(), 4*time.Second)
			defer cancel()
			for _, ip := range ips {
				conn, err := dial(ctx, network, net.JoinHostPort(ip.Unmap().String(), port))
				if err == nil {
					return conn, nil
				}
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
			}
			return nil, errors.New("push connection failed")
		},
	}
	// RoundTrip performs exactly one request and never follows a redirect.
	return tr.RoundTrip(req)
}

package mediagen

import (
	"context"
	"crypto/tls"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/netpolicy"
)

// Provider-reported delivery URLs use a separate credential-free client.
// Only exact configured origins are permitted. DNS answers are checked and
// pinned on every dial, with no environment proxy, cookies or redirects.
func newDownloadClient() *http.Client {
	transport := &http.Transport{
		DialContext:         publicDial(net.DefaultResolver.LookupNetIP, net.InterfaceAddrs, (&net.Dialer{Timeout: 8 * time.Second}).DialContext),
		TLSClientConfig:     &tls.Config{MinVersion: tls.VersionTLS12},
		TLSHandshakeTimeout: 8 * time.Second, ResponseHeaderTimeout: 15 * time.Second,
		MaxResponseHeaderBytes: 32 << 10, IdleConnTimeout: 30 * time.Second,
	}
	return &http.Client{Transport: transport, CheckRedirect: noRedirect}
}

var azurePlatformIP = netip.MustParseAddr("168.63.129.16")

func publicDial(lookup func(context.Context, string, string) ([]netip.Addr, error), interfaces func() ([]net.Addr, error), dial func(context.Context, string, string) (net.Conn, error)) func(context.Context, string, string) (net.Conn, error) {
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(address)
		if err != nil || network != "tcp" {
			return nil, api.ErrForbidden
		}
		var addrs []netip.Addr
		if literal, err := netip.ParseAddr(host); err == nil {
			addrs = []netip.Addr{literal}
		} else {
			addrs, err = lookup(ctx, "ip", strings.TrimSuffix(host, ".")+".")
			if err != nil || len(addrs) == 0 || len(addrs) > 64 {
				return nil, api.ErrForbidden
			}
		}
		assigned, err := interfaces()
		if err != nil {
			return nil, api.ErrForbidden
		}
		local := map[netip.Addr]bool{}
		for _, a := range assigned {
			prefix, e := netip.ParsePrefix(a.String())
			if e != nil {
				return nil, api.ErrForbidden
			}
			local[prefix.Addr().Unmap()] = true
		}
		for _, a := range addrs {
			ip := a.Unmap()
			if !netpolicy.PublicAddress(ip) || ip == azurePlatformIP || local[ip] {
				return nil, api.ErrForbidden
			}
		}
		for _, ip := range addrs {
			c, err := dial(ctx, network, net.JoinHostPort(ip.Unmap().String(), port))
			if err == nil {
				return c, nil
			}
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
		}
		return nil, errResponse
	}
}

func (p *httpProvider) download(ctx context.Context, raw, kind string) (Asset, error) {
	if len(raw) > 8192 {
		return Asset{}, api.ErrForbidden
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Opaque != "" || u.Fragment != "" || strings.Contains(u.Host, "%") {
		return Asset{}, api.ErrForbidden
	}
	ok := false
	for _, origin := range p.ep.MediaDownloadOrigins {
		if strings.EqualFold(origin, u.Scheme+"://"+u.Host) {
			ok = true
			break
		}
	}
	if !ok {
		return Asset{}, api.ErrForbidden
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return Asset{}, api.ErrForbidden
	}
	resp, err := do(ctx, p.downloads, req)
	if err != nil {
		return Asset{}, err
	}
	return assetFrom(resp.Body, resp.ContentLength, kind)
}

package connectors

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/computer/security"
	"github.com/lamp-agent/lampos/computer/security/egress"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

type webDialer struct {
	rules      security.EgressRules
	lookup     func(context.Context, string, string) ([]netip.Addr, error)
	interfaces func() ([]net.Addr, error)
	connect    func(context.Context, string, string) (net.Conn, error)
}

func newWebDialer() webDialer {
	spec := security.Default()
	spec.EgressMode = security.EgressFiltered
	rules, _ := spec.EgressRules()
	return webDialer{rules: rules, lookup: net.DefaultResolver.LookupNetIP, interfaces: net.InterfaceAddrs, connect: (&net.Dialer{Timeout: 3 * time.Second}).DialContext}
}

var azurePlatformIP = netip.MustParseAddr("168.63.129.16")

func (d webDialer) dial(ctx context.Context, network, address string) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	host, port, err := net.SplitHostPort(address)
	if err != nil || network != "tcp" || port != "80" && port != "443" {
		return nil, api.ErrForbidden
	}
	scheme := "https"
	portNum := uint16(443)
	if port == "80" {
		scheme = "http"
		portNum = 80
	}
	if !egress.ValidPublicAuthority(scheme, address) {
		telemetry.AuditSSRFBlock(ctx, "web_tool")
		return nil, api.ErrForbidden
	}
	ips, err := d.lookup(ctx, "ip", strings.ToLower(host)+".")
	if err != nil || len(ips) == 0 || len(ips) > 64 {
		return nil, api.ErrForbidden
	}
	local, err := d.interfaces()
	if err != nil {
		return nil, api.ErrForbidden
	}
	assigned := make(map[netip.Addr]bool, len(local))
	for _, a := range local {
		prefix, err := netip.ParsePrefix(a.String())
		if err != nil {
			return nil, api.ErrForbidden
		}
		assigned[prefix.Addr().Unmap()] = true
	}
	// Validate all A/AAAA answers before trying any. Hand only these numeric addresses to the dialer.
	for _, ip := range ips {
		ip = ip.Unmap()
		if assigned[ip] || ip == azurePlatformIP || !d.rules.AllowsTCP(netip.AddrPortFrom(ip, portNum)) {
			telemetry.AuditSSRFBlock(ctx, "web_tool")
			return nil, api.ErrForbidden
		}
	}
	for _, ip := range ips {
		conn, err := d.connect(ctx, "tcp", net.JoinHostPort(ip.Unmap().String(), port))
		if err == nil {
			return conn, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
	}
	return nil, errors.New("public web host unavailable")
}

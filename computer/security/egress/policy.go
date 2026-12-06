// Package egress forwards HTTP requests only to deployment-declared public
// service origins. DNS answers are validated once per connection and the dial
// target is a numeric address from that same answer set.
package egress

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/computer/security"
)

var errDenied = errors.New("egress policy denied destination")

type origin struct {
	scheme string
	host   string
}

func (o origin) port() uint16 {
	if o.scheme == "https" {
		return 443
	}
	return 80
}

func validHost(s string) bool {
	if len(s) > 253 || strings.HasSuffix(s, ".") || !strings.Contains(s, ".") {
		return false
	}
	if _, err := netip.ParseAddr(s); err == nil {
		return false
	}
	parts := strings.Split(s, ".")
	// A DNS suffix containing a letter excludes alternative numeric IPv4
	// spellings that legacy clients could otherwise interpret as addresses.
	tld := parts[len(parts)-1]
	if len(tld) < 2 || tld[0] < 'a' || tld[0] > 'z' {
		return false
	}
	switch tld {
	case "localhost", "local", "test", "example", "invalid", "internal", "onion", "arpa":
		return false
	}
	for _, label := range parts {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for _, c := range []byte(label) {
			if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-') {
				return false
			}
		}
	}
	return true
}

func parseAuthority(scheme, authority string) (origin, error) {
	o := origin{scheme: strings.ToLower(scheme)}
	if o.scheme != "http" && o.scheme != "https" || strings.ContainsAny(authority, "[]") {
		return origin{}, errDenied
	}
	host := authority
	if strings.Contains(authority, ":") {
		var port string
		var err error
		host, port, err = net.SplitHostPort(authority)
		if err != nil || port != strconv.Itoa(int(o.port())) {
			return origin{}, errDenied
		}
	}
	o.host = strings.ToLower(host)
	if !validHost(o.host) {
		return origin{}, errDenied
	}
	return o, nil
}

// ValidPublicAuthority checks a public DNS name and the standard port for its HTTP scheme.
// Callers must also validate and pin the resolved address before opening a connection.
func ValidPublicAuthority(scheme, authority string) bool {
	_, err := parseAuthority(scheme, authority)
	return err == nil
}

func configuredOrigin(s string) (origin, error) {
	u, err := url.Parse(s)
	if err != nil || u.User != nil || u.Opaque != "" || u.RawPath != "" || u.Path != "" && u.Path != "/" || strings.ContainsAny(s, "?#") {
		return origin{}, errDenied
	}
	return parseAuthority(u.Scheme, u.Host)
}

// ValidateOrigins admits only distinct, exact public HTTP(S) service origins.
func ValidateOrigins(origins []string) error {
	if len(origins) == 0 || len(origins) > 64 {
		return errors.New("filtered egress requires 1..64 exact origins")
	}
	seen := make(map[origin]bool, len(origins))
	for _, raw := range origins {
		o, err := configuredOrigin(raw)
		if err != nil || seen[o] {
			return errors.New("invalid or duplicate egress origin")
		}
		seen[o] = true
	}
	return nil
}

// OriginDigest binds the sorted operator declarations in the existing portable
// snapshot format. The caller validates the list before using the digest.
func OriginDigest(origins []string) string {
	sorted := slices.Clone(origins)
	slices.Sort(sorted)
	raw, _ := json.Marshal(sorted)
	return fmt.Sprintf("%x", sha256.Sum256(raw))
}

// PolicyBinding preserves the snapshot wire format across hypervisors.
func PolicyBinding(originDigest string, s security.SandboxSecuritySpec) string {
	if s.EgressMode == security.EgressNone {
		return security.EgressNone
	}
	ports, _ := s.BlockedEgressPorts.MarshalJSON()
	content := fmt.Sprintf("%s\n%d\n%s", originDigest, s.MaxEgressBps, ports)
	return fmt.Sprintf("%x", sha256.Sum256([]byte(content)))
}

func (p *Proxy) dial(ctx context.Context, network, address string) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	host, port, err := net.SplitHostPort(address)
	if err != nil || network != "tcp" || port != "443" && port != "80" {
		return nil, errDenied
	}
	scheme := "https"
	if port == "80" {
		scheme = "http"
	}
	o, err := parseAuthority(scheme, address)
	if err != nil || !p.allowed[o] {
		return nil, errDenied
	}
	// The final dot suppresses DNS search suffix expansion.
	ips, err := p.lookup(ctx, "ip", host+".")
	if err != nil || len(ips) == 0 || len(ips) > 64 {
		return nil, errDenied
	}
	for _, ip := range ips {
		// The Go resolver can return A records encoded as mapped addresses.
		// Check and dial the same canonical address; URL literals are disallowed.
		if !p.rules.AllowsTCP(netip.AddrPortFrom(ip.Unmap(), o.port())) {
			return nil, errDenied
		}
	}
	var config *tls.Config
	if o.scheme == "https" {
		config = p.transport.TLSClientConfig.Clone()
		config.ServerName = o.host
	}
	for _, ip := range ips {
		conn, err := p.connectAddress(ctx, net.JoinHostPort(ip.Unmap().String(), port), config)
		if err == nil {
			return conn, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
	}
	return nil, errors.New("approved service unavailable")
}

// Select the address before the HTTP transport writes any request bytes. A
// service may publish an address which accepts TCP but stalls during TLS.
func (p *Proxy) connectAddress(ctx context.Context, address string, config *tls.Config) (net.Conn, error) {
	attempt := ctx
	if config != nil {
		var cancel context.CancelFunc
		attempt, cancel = context.WithTimeout(ctx, p.transport.TLSHandshakeTimeout)
		defer cancel()
	}
	raw, err := p.connect(attempt, "tcp", address)
	if err != nil {
		return nil, err
	}
	live, closeBudget := context.WithCancel(p.ctx)
	shaped := &limitedConn{Conn: raw, proxy: p, ctx: live, cancel: closeBudget}
	if config == nil {
		return shaped, nil
	}
	conn := tls.Client(shaped, config)
	if err := conn.HandshakeContext(attempt); err != nil {
		shaped.Close()
		return nil, err
	}
	return conn, nil
}

// Shape the encrypted bytes, including the handshake, before they reach the
// network. Closing a connection or proxy interrupts a pending reservation.
type limitedConn struct {
	net.Conn
	proxy  *Proxy
	ctx    context.Context
	cancel context.CancelFunc
}

func (c *limitedConn) Close() error {
	c.cancel()
	return c.Conn.Close()
}

func (c *limitedConn) Write(data []byte) (int, error) {
	var sent int
	for len(data) > 0 {
		size := min(len(data), c.proxy.outbound.Burst())
		if err := c.proxy.outbound.WaitN(c.ctx, size); err != nil {
			return sent, err
		}
		n, err := c.Conn.Write(data[:size])
		sent += n
		if err != nil {
			return sent, err
		}
		if n != size {
			return sent, io.ErrShortWrite
		}
		data = data[n:]
	}
	return sent, nil
}

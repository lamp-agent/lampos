package preview

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/pkg/admission"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/identity"
)

var domain = regexp.MustCompile(`^preview\.(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)*[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$`)
var dnsLabel = regexp.MustCompile(`^[a-z2-7]{52}$`)

type Host struct {
	ReportPanic  fault.Reporter
	Streams      *admission.StreamGate
	Base         *url.URL
	FrameOrigins []string
	Tickets      Tickets
	Signer       *identity.Authority
	Authorize    func(context.Context, identity.Claims) (context.Context, error)
	Dial         func(context.Context, identity.Claims) (net.Conn, error)
}

func ParseBase(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.User != nil || u.Path != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || strings.ContainsAny(raw, "*?#%\\") || strings.HasSuffix(u.Host, ":") || !domain.MatchString(u.Hostname()) || len(u.Hostname())+53 > 253 || (u.Scheme != "https" && !(u.Scheme == "http" && u.Hostname() == "preview.localhost")) {
		return nil, errors.New("invalid preview base origin")
	}
	if port := u.Port(); port != "" {
		v, e := strconv.Atoi(port)
		if e != nil || v < 1 || v > 65535 || strconv.Itoa(v) != port {
			return nil, errors.New("invalid preview port")
		}
		if (v == 443 && u.Scheme == "https") || (v == 80 && u.Scheme == "http") {
			u.Host = u.Hostname()
		}
	}
	return u, nil
}

func (h *Host) Issue(ctx context.Context, grant identity.PreviewGrant) (string, time.Time, error) {
	raw, exp, err := h.Signer.MintPreview(grant, h.Base.String())
	if err != nil {
		return "", time.Time{}, err
	}
	id := Label(raw)
	if err = h.Tickets.Put(ctx, id, raw, exp); err != nil {
		return "", time.Time{}, err
	}
	return h.Base.Scheme + "://" + id + "." + h.Base.Host + "/", exp, nil
}

// Route takes ownership of the entire wildcard namespace including invalid tickets.
func (h *Host) Route(main http.Handler) http.Handler {
	// Preview requests carry capabilities in the hostname. Use a fresh diagnostic
	// ID, and never audit guest-generated response statuses as platform decisions.
	guest := fault.Guard(http.HandlerFunc(h.servePreview), nil, h.ReportPanic, nil)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !h.OwnsHost(r.Host) {
			main.ServeHTTP(w, r)
			return
		}
		guest.ServeHTTP(w, r)
	})
}

// OwnsHost includes malformed or expired preview tickets on the dedicated origin.
func (h *Host) OwnsHost(hostname string) bool {
	if h == nil || h.Base == nil {
		return false
	}
	if host, _, err := net.SplitHostPort(hostname); err == nil {
		hostname = host
	}
	hostname = strings.TrimRight(strings.ToLower(hostname), ".")
	base := h.Base.Hostname()
	return hostname == base || strings.HasSuffix(hostname, "."+base)
}

func (h *Host) servePreview(w http.ResponseWriter, r *http.Request) {
	label, _, _ := strings.Cut(strings.ToLower(r.Host), ".")
	w.Header().Set("Cache-Control", "no-store")
	if !dnsLabel.MatchString(label) || !strings.EqualFold(r.Host, label+"."+h.Base.Host) || h.Signer == nil || h.Tickets == nil {
		http.NotFound(w, r)
		return
	}
	token, err := h.Tickets.Get(r.Context(), label)
	if err != nil || Label(token) != label {
		http.NotFound(w, r)
		return
	}
	c, err := h.Signer.VerifyPreview(token, h.Base.String())
	if err != nil {
		http.NotFound(w, r)
		return
	}
	ctx, cancel := context.WithDeadline(r.Context(), time.Unix(c.ExpiresAt, 0))
	defer cancel()
	bound, err := h.Authorize(ctx, c)
	if err != nil {
		http.Error(w, "forbidden", 403)
		return
	}
	lease := h.Streams.AdmitHTTP(w, c.Owner(), admission.DesktopStream)
	if lease == nil {
		return
	}
	defer lease.Release()
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		defer cancel()
		var incident error
		defer fault.Recover(ctx, fault.RequestTraceID(ctx), h.ReportPanic, &incident)
		h.monitorScope(ctx, c)
	}()
	defer func() { cancel(); <-stopped }()
	h.proxy(bound, w, r, c)
}

// Streaming HTML, SSE and hijacked WebSockets share the same expiry and
// revocation bound. Each request cancels its monitor when the response ends.
func (h *Host) monitorScope(ctx context.Context, c identity.Claims) {
	tick := time.NewTicker(5 * time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			check, stop := context.WithTimeout(ctx, 3*time.Second)
			_, err := h.Authorize(check, c)
			stop()
			if err != nil {
				return
			}
		}
	}
}

var requestHeaders = []string{"Accept", "Accept-Encoding", "Accept-Language", "Content-Type", "If-None-Match", "If-Modified-Since", "Range", "Sec-WebSocket-Key", "Sec-WebSocket-Version", "Sec-WebSocket-Protocol", "Sec-WebSocket-Extensions"}
var responseHeaders = []string{"Content-Type", "Content-Encoding", "Content-Range", "Accept-Ranges", "Etag", "Last-Modified", "Content-Disposition", "Sec-WebSocket-Accept", "Sec-WebSocket-Protocol", "Sec-WebSocket-Extensions"}

func selectHeaders(src http.Header, names []string) http.Header {
	out := make(http.Header)
	for _, key := range names {
		for _, v := range src.Values(key) {
			out.Add(key, v)
		}
	}
	return out
}

func (h *Host) proxy(ctx context.Context, w http.ResponseWriter, r *http.Request, c identity.Claims) {
	origin := h.Base.Scheme + "://" + strings.ToLower(r.Host)
	ws := strings.EqualFold(r.Header.Get("Upgrade"), "websocket")
	if !slices.Contains([]string{"GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"}, r.Method) || r.URL.IsAbs() || r.Header.Get("Service-Worker") != "" || (r.Header.Get("Upgrade") != "" && !ws) || ws && r.Method != "GET" ||
		len(r.Header.Values("Origin")) > 1 || (r.Header.Get("Origin") != "" && r.Header.Get("Origin") != origin) ||
		(strings.EqualFold(r.Header.Get("Sec-Fetch-Site"), "cross-site") && (ws || r.Method != "GET" && r.Method != "HEAD")) {
		http.Error(w, "forbidden", 403)
		return
	}

	dst := "127.0.0.1:" + strconv.Itoa(c.PreviewPort)
	out := r.Clone(ctx)
	out.URL.Scheme = "http"
	out.URL.Host = dst
	out.RequestURI = ""
	out.Host = dst
	out.Header = selectHeaders(r.Header, requestHeaders)
	out.Trailer = nil
	out.Close = false
	if ws {
		out.Header.Set("Connection", "Upgrade")
		out.Header.Set("Upgrade", "websocket")
		out.Header.Set("Origin", "http://"+dst)
	}
	tr := &http.Transport{DisableKeepAlives: true, DisableCompression: true, ResponseHeaderTimeout: 30 * time.Second, MaxResponseHeaderBytes: 64 << 10,
		DialContext: func(_ context.Context, _, _ string) (conn net.Conn, err error) {
			defer fault.Recover(ctx, fault.RequestTraceID(ctx), h.ReportPanic, &err)
			return h.Dial(ctx, c)
		}}
	defer tr.CloseIdleConnections()
	resp, err := tr.RoundTrip(out)
	if err != nil {
		var incident *fault.Fault
		if errors.As(err, &incident) && incident.Category() == fault.InternalInvariant {
			fault.WriteHTTP(w, incident)
			return
		}
		http.Error(w, "preview unavailable", 502)
		return
	}
	defer resp.Body.Close()
	headers := selectHeaders(resp.Header, responseHeaders)
	headers.Set("Cache-Control", "no-store")
	headers.Set("X-Content-Type-Options", "nosniff")
	headers.Set("Referrer-Policy", "no-referrer")
	headers.Set("Origin-Agent-Cluster", "?1")
	headers.Set("Permissions-Policy", "camera=(), microphone=(), geolocation=(), display-capture=(), payment=(), usb=(), serial=(), hid=(), clipboard-read=(), clipboard-write=()")
	ancestors := strings.Join(h.FrameOrigins, " ")
	if ancestors == "" {
		ancestors = "'none'"
	}
	wsOrigin := "ws" + strings.TrimPrefix(origin, "http")
	headers.Set("Content-Security-Policy", "sandbox allow-scripts allow-same-origin allow-forms; default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; connect-src 'self' "+wsOrigin+"; worker-src 'none'; object-src 'none'; base-uri 'self'; form-action 'self'; frame-ancestors "+ancestors)
	if location := resp.Header.Get("Location"); location != "" {
		u, e := url.Parse(location)
		if e != nil || u.User != nil || u.Opaque != "" || strings.ContainsAny(location, "\\\r\n") || strings.HasPrefix(location, "//") || strings.HasPrefix(u.EscapedPath(), "//") || ((u.Host != "" || u.Scheme != "") && !(u.Scheme == "http" && u.Host == dst)) {
			http.Error(w, "external preview redirect denied", 502)
			return
		}
		if u.Host != "" {
			u.Host = ""
			u.Scheme = ""
		}
		headers.Set("Location", u.String())
	}
	if resp.StatusCode == http.StatusSwitchingProtocols {
		upstream, ok := resp.Body.(io.ReadWriteCloser)
		if !ws || !ok || !strings.EqualFold(resp.Header.Get("Upgrade"), "websocket") {
			http.Error(w, "invalid preview upgrade", 502)
			return
		}
		headers.Set("Upgrade", "websocket")
		headers.Set("Connection", "Upgrade")
		relay(ctx, w, upstream, headers)
		return
	}
	for k, v := range headers {
		w.Header()[k] = v
	}
	w.WriteHeader(resp.StatusCode)
	// Flush streaming responses without buffering SSE until the guest closes.
	rc := http.NewResponseController(w)
	buf := make([]byte, 32<<10)
	for {
		n, err := resp.Body.Read(buf)
		if n > 0 {
			if e := rc.SetWriteDeadline(time.Now().Add(5 * time.Second)); e != nil && !errors.Is(e, http.ErrNotSupported) {
				return
			}
			if _, e := w.Write(buf[:n]); e != nil {
				return
			}
			if rc.Flush() != nil {
				return
			}
			_ = rc.SetWriteDeadline(time.Time{})
		}
		if err != nil {
			return
		}
	}
}

func relay(ctx context.Context, w http.ResponseWriter, up io.ReadWriteCloser, headers http.Header) {
	front, rw, err := http.NewResponseController(w).Hijack()
	if err != nil {
		http.Error(w, "websocket unavailable", 502)
		return
	}
	defer front.Close()
	if front.SetWriteDeadline(time.Now().Add(5*time.Second)) != nil {
		return
	}
	if _, err = fmt.Fprint(rw, "HTTP/1.1 101 Switching Protocols\r\n"); err != nil {
		return
	}
	if err = headers.Write(rw); err != nil {
		return
	}
	if _, err = fmt.Fprint(rw, "\r\n"); err != nil {
		return
	}
	if err = rw.Flush(); err != nil {
		return
	}
	done := make(chan struct{}, 2)
	go func() { _, _ = io.Copy(timedTunnel{up}, rw.Reader); done <- struct{}{} }()
	go func() { _, _ = io.Copy(timedTunnel{front}, up); done <- struct{}{} }()
	remaining := 2
	select {
	case <-ctx.Done():
	case <-done:
		remaining--
	}
	_ = up.Close()
	_ = front.Close()
	for range remaining {
		<-done
	}
}

// The upgraded response body exposes only io.ReadWriteCloser, even if
// the underlying tunnel is a net.Conn. Bound both directions independently.
type timedTunnel struct{ io.WriteCloser }

func (w timedTunnel) Write(p []byte) (int, error) {
	// A hijacked bufio.Reader can call WriteTo with an empty prefix.
	// Synchronous guest tunnels need not accept a zero-byte handshake.
	if len(p) == 0 {
		return 0, nil
	}
	if c, ok := w.WriteCloser.(net.Conn); ok {
		if err := c.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
			return 0, err
		}
		return c.Write(p)
	}
	timer := time.AfterFunc(5*time.Second, func() { _ = w.Close() })
	defer timer.Stop()
	return w.WriteCloser.Write(p)
}

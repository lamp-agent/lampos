package gateway

import (
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/pkg/admission"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

func callProxyTarget(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("realtime_url requires an HTTP service address")
	}
	return u, nil
}

func (s *service) proxyCall(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("call_id")
	value, ok := presentedCallTicket(r.Header)
	if !ok || !validCallID(id) {
		callProblem(w, 401, "invalid_call_ticket")
		return
	}
	ticket, err := s.access.verify(value, id, time.Now())
	if err != nil || ticket.LiveKit || ticket.Managed != strings.HasSuffix(r.URL.Path, "/ws") {
		callProblem(w, 401, "invalid_call_ticket")
		return
	}
	if err := s.guardOrgRole(r.Context(), ticket.Owner, "member"); err != nil {
		fail(w, err)
		return
	}
	if !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
		callProblem(w, 426, "websocket_required")
		return
	}
	// Check the original browser origin before replacing Host and stripping
	// browser credentials on the internal hop.
	if origins := r.Header.Values("Origin"); len(origins) > 0 {
		if len(origins) != 1 {
			callProblem(w, 403, "invalid_origin")
			return
		}
		origin, err := browserOrigin(origins[0])
		if err != nil {
			callProblem(w, 403, "invalid_origin")
			return
		}
		u, _ := url.Parse(origin)
		if !strings.EqualFold(u.Host, r.Host) && len(s.desktopOrigins(r)) == 0 {
			callProblem(w, 403, "invalid_origin")
			return
		}
	}
	lease := s.streams.AdmitHTTP(w, ticket.Owner, admission.MediaStream)
	if lease == nil {
		return
	}
	defer lease.Release()
	target, err := callProxyTarget(s.config.RealtimeURL)
	if err != nil {
		callProblem(w, 503, "realtime_unavailable")
		return
	}
	proxy := httputil.ReverseProxy{
		Transport: telemetry.Transport(http.DefaultTransport),
		Rewrite: func(p *httputil.ProxyRequest) {
			p.SetURL(target)
			p.Out.URL.RawQuery = ""
			// Forward the WS handshake and the verified call capability only.
			for name := range p.Out.Header {
				switch strings.ToLower(name) {
				case "upgrade", "connection", "sec-websocket-key", "sec-websocket-version", "sec-websocket-protocol", "sec-websocket-extensions", "authorization":
				default:
					p.Out.Header.Del(name)
				}
			}
		},
		ModifyResponse: func(resp *http.Response) error {
			if resp.StatusCode == http.StatusSwitchingProtocols {
				return nil
			}
			if resp.StatusCode < 400 || resp.StatusCode > 599 {
				return errors.New("realtime returned an invalid handshake status")
			}
			return fault.RedactHTTPError(resp, func(code string) bool {
				switch code {
				case "realtime_unavailable", "call_registry_unavailable", "call_unavailable", "invalid_call_ticket", "draining":
					return true
				}
				return false
			})
		},
		ErrorLog:     log.New(io.Discard, "", 0),
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, _ error) { callProblem(w, 503, "realtime_unavailable") },
	}
	proxy.ServeHTTP(w, r)
}

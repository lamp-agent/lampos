package app

import (
	"errors"
	"mime"
	"net/http"
	"net/http/httputil"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/admission"
)

// The upstream gateway authenticates the tenant. Only a successful handshake
// or event stream reserves relay capacity for the lifetime of the BFF hop.
func (a *Server) serveRelay(base *httputil.ReverseProxy, w http.ResponseWriter, r *http.Request) {
	relay := *base
	var lease *admission.StreamLease
	defer func() {
		if lease != nil {
			lease.Release()
		}
	}()
	relay.ModifyResponse = func(resp *http.Response) error {
		if base.ModifyResponse != nil {
			if err := base.ModifyResponse(resp); err != nil {
				return err
			}
		}
		class := admission.EventStream
		if resp.StatusCode == http.StatusSwitchingProtocols {
			class = admission.DesktopStream
		} else {
			media, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type"))
			if resp.StatusCode != http.StatusOK || media != "text/event-stream" {
				return nil
			}
		}
		var err error
		lease, err = a.streams.AcquireRelay(class)
		return err
	}
	relay.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
		if errors.Is(err, api.ErrQuotaExceeded) {
			admission.WriteStreamError(w, err)
			return
		}
		base.ErrorHandler(w, r, err)
	}
	relay.ServeHTTP(w, r)
}

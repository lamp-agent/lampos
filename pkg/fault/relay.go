package fault

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
)

// RedactHTTPError rebuilds an error received from a service or an intermediary.
// A caller may retain additional published machine codes and schema field names.
// The peer's free text, arbitrary headers and trailers stay on the internal hop.
func RedactHTTPError(resp *http.Response, publicCode func(string) bool, publicFields ...string) error {
	status := resp.StatusCode
	if status < 400 || status > 599 {
		return nil
	}
	defer resp.Body.Close()
	var peer Envelope
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4097))
	if err == nil && len(body) <= 4096 {
		if json.Unmarshal(body, &peer) != nil {
			peer = Envelope{}
		}
	}
	f := HTTP(status, "", nil)
	standard := ByCode(peer.Code)
	switch {
	case standard.Error() == peer.Code && standard.HTTPStatus() == status:
		f = standard
	case peer.Code == "internal_error" && peer.Category == InternalInvariant && (status == 502 || status == 504):
		f = standard.RelayStatus(status)
	case publicCode(peer.Code):
		f = HTTP(status, peer.Code, nil)
	}
	e := f.Envelope(RequestTraceID(resp.Request.Context()))
	if e.Code == "invalid_request" && slices.Contains(publicFields, peer.Field) {
		e.Field = peer.Field
	}
	headers := make(http.Header)
	if seconds, err := strconv.ParseUint(resp.Header.Get("Retry-After"), 10, 31); err == nil && seconds > 0 {
		headers.Set("Retry-After", strconv.FormatUint(seconds, 10))
		if e.Retryable || e.Category == CapacityExhausted {
			e.RetryAfterSeconds = int64(seconds)
		}
	} else if e.RetryAfterSeconds > 0 {
		headers.Set("Retry-After", strconv.FormatInt(e.RetryAfterSeconds, 10))
	}
	if status == http.StatusUnauthorized && resp.Header.Get("WWW-Authenticate") == "Bearer" {
		headers.Set("WWW-Authenticate", "Bearer")
	}
	if status == http.StatusMethodNotAllowed {
		var allowed []string
		for _, method := range strings.Split(resp.Header.Get("Allow"), ",") {
			switch method = strings.TrimSpace(method); method {
			case "GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS":
				allowed = append(allowed, method)
			}
		}
		if len(allowed) > 0 {
			headers.Set("Allow", strings.Join(allowed, ", "))
		}
	}
	if status == http.StatusUpgradeRequired && resp.Header.Get("Sec-WebSocket-Version") == "13" {
		headers.Set("Sec-WebSocket-Version", "13")
	}
	if status == http.StatusRequestedRangeNotSatisfiable {
		if size, ok := strings.CutPrefix(resp.Header.Get("Content-Range"), "bytes */"); ok {
			if n, err := strconv.ParseUint(size, 10, 63); err == nil {
				headers.Set("Content-Range", "bytes */"+strconv.FormatUint(n, 10))
			}
		}
	}
	data, err := json.Marshal(e)
	if err != nil {
		return err
	}
	resp.Body = io.NopCloser(bytes.NewReader(data))
	resp.ContentLength = int64(len(data))
	resp.Trailer = nil
	resp.Header = headers
	headers.Set("Cache-Control", "no-store")
	headers.Set("Content-Type", "application/json")
	headers.Set("Content-Length", strconv.Itoa(len(data)))
	return nil
}

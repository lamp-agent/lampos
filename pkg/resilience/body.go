package resilience

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api/traffic"
)

// CheckPublicJSON checks the outer request envelope before any serving-state
// lookup. Callers exclude raw file uploads and tunnels. The original bytes and
// closer reach the route decoder, which retains its own schema and size limit.
func CheckPublicJSON(w http.ResponseWriter, r *http.Request, limit int64) error {
	if r.Body == nil || r.ContentLength == 0 {
		return nil
	}
	if r.ContentLength > limit {
		return &http.MaxBytesError{Limit: limit}
	}
	// A client that trickles an envelope must release the connection and its
	// bounded buffer. A tighter request context also bounds the socket read.
	ctrl := http.NewResponseController(w)
	readEnd := time.Now().Add(45 * time.Second)
	if end, ok := r.Context().Deadline(); ok && end.Before(readEnd) {
		readEnd = end
	}
	if ctrl.SetReadDeadline(readEnd) == nil {
		defer ctrl.SetReadDeadline(time.Time{})
	}
	original := r.Body
	b, err := io.ReadAll(http.MaxBytesReader(w, original, limit))
	if err != nil {
		return err
	}
	r.Body = struct {
		io.Reader
		io.Closer
	}{bytes.NewReader(b), original}
	// Only JSON object members can label a request. Array datasets, model
	// text and nested tool parameters do not grant traffic provenance.
	if first := bytes.TrimSpace(b); len(first) == 0 || first[0] != '{' {
		return nil
	}
	if bytes.IndexAny(b, "_-\\") < 0 {
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	if _, err = dec.Token(); err != nil {
		return nil
	}
	var raw json.RawMessage
	for dec.More() {
		key, err := dec.Token()
		if err != nil {
			return nil
		}
		k, _ := key.(string)
		switch strings.ToLower(k) {
		case "traffic_class", "drill_id", "drill_run", "chaos_token", "x-lamp-chaos-token", "x-lamp-drill-run", "x-lamp-traffic-class":
			return ErrChaosOnRealUserForbidden
		}
		if err = dec.Decode(&raw); err != nil {
			return nil
		}
		switch strings.ToLower(k) {
		case "app_id", "user_id", "tenant_id", "actor_id":
			var id string
			if json.Unmarshal(raw, &id) == nil && traffic.Reserved(id) {
				return ErrChaosOnRealUserForbidden
			}
		}
	}
	return nil
}

// Package a2a implements the tasks/* JSON-RPC binding of A2A v0.1.0.
// The authenticated gateway owns routing and all access to the run service.
package a2a

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"mime"
	"net/http"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
)

type request struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}
type response struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}
type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

var (
	parseFailure    = &rpcError{-32700, "Parse error"}
	invalidRequest  = &rpcError{-32600, "Invalid Request"}
	noMethod        = &rpcError{-32601, "Method not found"}
	badParams       = &rpcError{-32602, "Invalid params"}
	internalFailure = &rpcError{-32603, "Internal error"}
	noTask          = &rpcError{-32001, "Task not found"}
	notCancelable   = &rpcError{-32002, "Task cannot be canceled"}
	noPush          = &rpcError{-32003, "Push notifications are unavailable"}
	unsupported     = &rpcError{-32004, "Operation not supported"}
	badContent      = &rpcError{-32005, "Incompatible content types"}
	denied          = &rpcError{-32008, "Authorization failed"}
	badState        = &rpcError{-32009, "Invalid task state for operation"}
	limited         = &rpcError{-32010, "Rate limit exceeded"}
	unavailable     = &rpcError{-32011, "Resource unavailable"}
)

func rpcFailure(method string, err error) *rpcError {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, fs.ErrNotExist):
		return noTask
	case errors.Is(err, api.ErrForbidden):
		return denied
	case errors.Is(err, api.ErrQuotaExceeded):
		return limited
	case errors.Is(err, api.ErrInvalid):
		return badParams
	case errors.Is(err, api.ErrConflict), errors.Is(err, api.ErrRunCanceled):
		if method == "tasks/cancel" {
			return notCancelable
		}
		return badState
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return unavailable
	default:
		return internalFailure
	}
}

func jsonResponse(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func reply(id json.RawMessage, result any, failure *rpcError) response {
	if failure != nil {
		result = nil
	}
	return response{JSONRPC: "2.0", ID: id, Result: result, Error: failure}
}

func decode(raw []byte, out any) bool {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	return dec.Decode(out) == nil
}

// encoding/json silently accepts duplicate and case-folded struct keys.
// Reject ambiguous envelopes and nested decisions before touching a run.
func unambiguous(raw []byte) bool {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var walk func(int) bool
	walk = func(depth int) bool {
		if depth > 32 {
			return false
		}
		t, err := dec.Token()
		if err != nil {
			return false
		}
		switch t {
		case json.Delim('{'):
			seen := map[string]bool{}
			for dec.More() {
				k, err := dec.Token()
				key, ok := k.(string)
				key = strings.ToLower(key)
				if err != nil || !ok || seen[key] || !walk(depth+1) {
					return false
				}
				seen[key] = true
			}
		case json.Delim('['):
			for dec.More() {
				if !walk(depth + 1) {
					return false
				}
			}
		default:
			return true
		}
		_, err = dec.Token()
		return err == nil
	}
	return walk(0)
}

func readRPC(w http.ResponseWriter, r *http.Request) (request, *rpcError) {
	var q request
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "application/json" {
		return q, invalidRequest
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
	if err != nil || !utf8.Valid(raw) || !json.Valid(raw) {
		return q, parseFailure
	}
	if !unambiguous(raw) || !decode(raw, &q) || q.JSONRPC != "2.0" || q.Method == "" || len(q.ID) == 0 || len(q.ID) > 1024 {
		return request{}, invalidRequest
	}
	id := q.ID[0]
	if id != '"' && id != '-' && (id < '0' || id > '9') {
		return request{}, invalidRequest
	}
	return q, nil
}

func validIdentifier(s string, n int) bool {
	return s != "" && len(s) <= n && s == strings.TrimSpace(s) && !strings.ContainsFunc(s, unicode.IsControl)
}

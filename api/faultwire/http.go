// Package faultwire defines the HTTP error representation shared by lamp's services.
package faultwire

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strconv"
)

// The response header is set by the server. Incoming diagnostic IDs are never reflected.
const TraceHeader = "X-Lamp-Trace-Id"

type Category string

const (
	CognitiveRecoverable Category = "COGNITIVE_RECOVERABLE"
	TransientUpstream    Category = "TRANSIENT_UPSTREAM"
	CapacityExhausted    Category = "CAPACITY_EXHAUSTED"
	PolicyViolation      Category = "POLICY_VIOLATION"
	ClientInvalid        Category = "CLIENT_INVALID"
	InternalInvariant    Category = "INTERNAL_INVARIANT"
)

type Envelope struct {
	Category          Category `json:"category"`
	Code              string   `json:"code"`
	Message           string   `json:"message"`
	TraceID           string   `json:"trace_id"`
	Retryable         bool     `json:"retryable"`
	Field             string   `json:"field,omitempty"`
	RetryAfterSeconds int64    `json:"retry_after_seconds,omitempty"`
}

func CleanTraceID(id string) string {
	if len(id) != 32 || id == "00000000000000000000000000000000" {
		return ""
	}
	for i := range len(id) {
		c := id[i]
		if !(c >= 'a' && c <= 'f' || c >= '0' && c <= '9') {
			return ""
		}
	}
	return id
}
func NewTraceID() string {
	var b [16]byte
	rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// TraceID returns a server diagnostic identifier even for standalone handlers
// without an active exporter.
func TraceID(w http.ResponseWriter) string {
	if id := CleanTraceID(w.Header().Get(TraceHeader)); id != "" {
		return id
	}
	id := NewTraceID()
	w.Header().Set(TraceHeader, id)
	return id
}

func WriteHTTP(w http.ResponseWriter, status int, e Envelope) {
	if e.TraceID = CleanTraceID(e.TraceID); e.TraceID == "" {
		e.TraceID = TraceID(w)
	}
	w.Header().Set(TraceHeader, e.TraceID)
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	if e.RetryAfterSeconds > 0 {
		if seconds, err := strconv.ParseInt(w.Header().Get("Retry-After"), 10, 63); err == nil && seconds > e.RetryAfterSeconds {
			e.RetryAfterSeconds = seconds
		}
		w.Header().Set("Retry-After", strconv.FormatInt(e.RetryAfterSeconds, 10))
	}
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(e)
}

// WriteDraining rejects new work while a serving process completes its drain.
func WriteDraining(w http.ResponseWriter) {
	const status = http.StatusServiceUnavailable
	WriteHTTP(w, status, Envelope{Category: TransientUpstream, Code: "draining", Message: http.StatusText(status), Retryable: true, RetryAfterSeconds: 1})
}

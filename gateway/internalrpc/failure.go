package internalrpc

import (
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/fault"
)

// The runtime may attach bounded, typed recovery metadata. Internal messages,
// stack traces and unverified text are never reflected to an end user.
type Failure struct {
	Code              string         `json:"code"`
	Category          fault.Category `json:"category,omitempty"`
	Status            int            `json:"status,omitempty"`
	Field             string         `json:"field,omitempty"`
	RetryAfterSeconds int64          `json:"retry_after_seconds,omitempty"`
	TraceID           string         `json:"trace_id,omitempty"`
}

// FromEnvelope preserves only the fault metadata allowed on the runtime wire.
func FromEnvelope(e fault.Envelope, status int) Failure {
	return Failure{Code: e.Code, Category: e.Category, Status: status, Field: e.Field, RetryAfterSeconds: e.RetryAfterSeconds, TraceID: e.TraceID}
}

func (e Failure) Error() string { return "runtime RPC failed" }

func (e Failure) Unwrap() error {
	var cause error
	switch e.Code {
	case "invalid_request":
		cause = api.ErrInvalid
	case "forbidden":
		return api.ErrForbidden
	case "conflict":
		return api.ErrConflict
	case "quota_exceeded":
		cause = api.ErrQuotaExceeded
	case "internal_error":
		return fault.New(fault.InternalInvariant, nil).LinkedIncident(e.TraceID)
	default:
		return fault.ByCode(e.Code)
	}
	if e.Category == fault.ClientInvalid && cause == api.ErrInvalid {
		// Only our public turn schema can name a field across this trust boundary.
		field := ""
		switch e.Field {
		case "attachment_ids", "body", "text":
			field = e.Field
		}
		return fault.InvalidField(field, e.Status, cause)
	}
	if e.Category == fault.CapacityExhausted && cause == api.ErrQuotaExceeded && e.RetryAfterSeconds > 0 && e.RetryAfterSeconds <= int64((1<<63-1)/time.Second) {
		return fault.Limit(time.Duration(e.RetryAfterSeconds)*time.Second, cause)
	}
	return cause
}

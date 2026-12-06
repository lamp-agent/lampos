// Package fault owns the platform's failure categories, recovery decisions and
// safe public representation. Causes remain available to the originating service.
package fault

import (
	"context"
	"errors"
	"io/fs"
	"net"
	"net/http"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/faultwire"
)

type Category = faultwire.Category

const (
	CognitiveRecoverable = faultwire.CognitiveRecoverable
	TransientUpstream    = faultwire.TransientUpstream
	CapacityExhausted    = faultwire.CapacityExhausted
	PolicyViolation      = faultwire.PolicyViolation
	ClientInvalid        = faultwire.ClientInvalid
	InternalInvariant    = faultwire.InternalInvariant
)

type Recovery string

const (
	CorrectTool   Recovery = "CORRECT_TOOL"
	RetryUpstream Recovery = "RETRY_UPSTREAM"
	StopCapacity  Recovery = "STOP_CAPACITY"
	BlockPolicy   Recovery = "BLOCK_POLICY"
	RejectClient  Recovery = "REJECT_CLIENT"
	Isolate       Recovery = "ISOLATE"
)

type rule struct {
	category Category
	recovery Recovery
	status   int
	code     string
}

var rules = [...]rule{
	{CognitiveRecoverable, CorrectTool, 422, "tool_input_invalid"},
	{TransientUpstream, RetryUpstream, 503, "upstream_unavailable"},
	{CapacityExhausted, StopCapacity, 429, "quota_exceeded"},
	{PolicyViolation, BlockPolicy, 403, "forbidden"},
	{ClientInvalid, RejectClient, 400, "invalid_request"},
	{InternalInvariant, Isolate, 500, "internal_error"},
}

type Envelope = faultwire.Envelope

type Fault struct {
	rule       rule
	cause      error
	field      string
	retryAfter time.Duration
	incidentID string
}

func New(category Category, cause error) *Fault {
	for _, r := range rules {
		if r.category == category {
			f := &Fault{rule: r, cause: cause}
			if category == CapacityExhausted {
				f.retryAfter = time.Second
			}
			return f
		}
	}
	return &Fault{rule: rules[len(rules)-1], cause: cause}
}

func (f *Fault) normalized() rule {
	if f == nil || f.rule.category == "" {
		return rules[len(rules)-1]
	}
	return f.rule
}
func (f *Fault) Error() string { return f.normalized().code }
func (f *Fault) Unwrap() error {
	if f == nil {
		return nil
	}
	return f.cause
}
func (f *Fault) Category() Category { return f.normalized().category }
func (f *Fault) Recovery() Recovery { return f.normalized().recovery }
func (f *Fault) HTTPStatus() int    { return f.normalized().status }

// HTTP adapts an existing protocol status and a public code defined by the
// service. Callers must supply a published constant, never arbitrary remote text.
func HTTP(status int, publicCode string, cause error) *Fault {
	var cat Category
	switch {
	case status == 429:
		cat = CapacityExhausted
	case status == 401 || status == 403:
		cat = PolicyViolation
	case status == 408 || status == 502 || status == 503 || status == 504:
		cat = TransientUpstream
	case status >= 400 && status < 500:
		cat = ClientInvalid
	default:
		cat = InternalInvariant
	}
	if status < 400 || status > 599 {
		return New(InternalInvariant, cause)
	}
	f := New(cat, cause)
	f.rule.status = status
	if validLabel(publicCode) {
		f.rule.code = publicCode
	}
	return f
}

func validLabel(s string) bool {
	if len(s) == 0 || len(s) > 80 {
		return false
	}
	for i, c := range []byte(s) {
		if c >= 'a' && c <= 'z' || i > 0 && (c == '_' || c >= '0' && c <= '9') {
			continue
		}
		return false
	}
	return true
}

// InvalidField identifies a schema field chosen by the caller. It never
// includes the input value. Conflict and semantic validation use 409 and 422.
func InvalidField(field string, status int, cause error) *Fault {
	if status != 400 && status != 409 && status != http.StatusRequestEntityTooLarge && status != 422 {
		status = 400
	}
	f := HTTP(status, "invalid_request", cause)
	if validLabel(field) {
		f.field = field
	}
	return f
}

var ErrMaintenance = errors.New("maintenance mode")

// Maintenance rejects new work while allowing authorized reads and cleanup.
func Maintenance() *Fault {
	return HTTP(429, "maintenance_mode", ErrMaintenance)
}

func Limit(retryAfter time.Duration, cause error) *Fault {
	f := New(CapacityExhausted, cause)
	if retryAfter > 0 {
		f.retryAfter = retryAfter
	}
	return f
}
func (f *Fault) Envelope(traceID string) Envelope {
	r := f.normalized()
	if f != nil && f.incidentID != "" {
		traceID = f.incidentID
	}
	e := Envelope{Category: r.category, Code: r.code, Message: http.StatusText(r.status), TraceID: faultwire.CleanTraceID(traceID), Retryable: r.recovery == RetryUpstream}
	switch e.Code {
	case "tool_input_invalid":
		e.Message = "Check the tool input against its schema and submit corrected arguments."
	case "model_output_degenerate":
		e.Message = "The model response stopped after repeated output."
	case "tool_retry_limit":
		e.Message = "The same tool call failed repeatedly."
	}
	if e.Message == "" {
		e.Message = "Request failed"
	}
	if f != nil {
		e.Field = f.field
		if f.retryAfter > 0 {
			e.RetryAfterSeconds = int64((f.retryAfter-1)/time.Second) + 1
		}
	}
	return e
}

// LinkedIncident associates an already reported invariant with a trusted
// service's diagnostic record. The original fault can be reused by callers.
func (f *Fault) LinkedIncident(id string) *Fault {
	if f == nil || f.Category() != InternalInvariant || faultwire.CleanTraceID(id) == "" {
		return f
	}
	copy := *f
	copy.incidentID = id
	return &copy
}

// ToolRetryLimit records the repeated failure that stopped this model loop.
func ToolRetryLimit(cause error) *Fault {
	f := New(CognitiveRecoverable, cause)
	f.rule.code = "tool_retry_limit"
	return f
}

// ModelDegeneration marks an interrupted generation whose published prefix prevents replay.
func ModelDegeneration(cause error) *Fault {
	f := New(CognitiveRecoverable, cause)
	f.rule.code = "model_output_degenerate"
	return f
}

// ByCode decodes the standard public fault codes at a trusted service hop.
// Unknown wire codes collapse to an opaque invariant.
func ByCode(code string) *Fault {
	if code == "maintenance_mode" {
		return Maintenance()
	}
	if code == "tool_retry_limit" {
		return ToolRetryLimit(nil)
	}
	if code == "model_output_degenerate" {
		return ModelDegeneration(nil)
	}

	for _, r := range rules {
		if r.code == code {
			return New(r.category, nil)
		}
	}
	return New(InternalInvariant, nil)
}

func Classify(err error) *Fault {
	if err == nil {
		return nil
	}
	var f *Fault
	if errors.As(err, &f) && f != nil {
		return f
	}
	var network net.Error
	switch {
	case errors.Is(err, api.ErrQuotaExceeded):
		var hint interface{ RetryDelay() time.Duration }
		if errors.As(err, &hint) {
			return Limit(hint.RetryDelay(), err)
		}
		return Limit(time.Second, err)
	case errors.Is(err, api.ErrForbidden):
		return New(PolicyViolation, err)
	case errors.Is(err, api.ErrInvalid):
		return New(ClientInvalid, err)
	case errors.Is(err, api.ErrConflict), errors.Is(err, api.ErrRunCanceled), errors.Is(err, context.Canceled):
		return HTTP(409, "conflict", err)
	case errors.Is(err, fs.ErrNotExist):
		return HTTP(404, "not_found", err)
	case errors.Is(err, api.ErrUnavailable), errors.Is(err, context.DeadlineExceeded), errors.As(err, &network) && network.Timeout():
		return New(TransientUpstream, err)
	default:
		return New(InternalInvariant, err)
	}
}

package api

import (
	"errors"
	"net/http"
	"strconv"
	"time"
)

// ErrUnavailable means a service could not serve a request due to a transient failure.
// Callers must separately establish that repeating the operation is safe.
var ErrUnavailable = errors.New("service unavailable")

// TransportError keeps URLs and low-level network diagnostics out of the
// public error string while retaining their type for the owning service.
type TransportError struct{ Cause error }

func (e TransportError) Error() string { return "service transport failed" }
func (e TransportError) Unwrap() error { return e.Cause }

// ParseRetryAfter reads an HTTP delay-seconds or HTTP-date value.
func ParseRetryAfter(value string, now time.Time) time.Duration {
	if sec, err := strconv.ParseUint(value, 10, 32); err == nil {
		return time.Duration(sec) * time.Second
	}
	if date, err := http.ParseTime(value); err == nil {
		return max(0, date.Sub(now))
	}
	return 0
}

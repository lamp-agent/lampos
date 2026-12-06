package fault

import (
	"context"
	"database/sql/driver"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"syscall"
	"time"
)

// UpstreamHTTP interprets the status of an authenticated outbound request.
// Credentials and endpoint configuration belong to the service. Rejection of
// those credentials is never attributed to the end user.
func UpstreamHTTP(status int, retryAfter time.Duration, cause error) *Fault {
	switch {
	case status == http.StatusTooManyRequests:
		return Limit(retryAfter, cause)
	case status == http.StatusRequestTimeout || status >= 500 && status <= 599:
		f := New(TransientUpstream, cause)
		f.retryAfter = max(0, retryAfter)
		return f
	default:
		return New(InternalInvariant, cause)
	}
}

// Transport classifies failures at an I/O boundary. An explicit upstream
// category takes precedence over the network error it wraps.
func Transport(err error) error {
	if err == nil || errors.Is(err, context.Canceled) {
		return err
	}
	var tagged *Fault
	if errors.As(err, &tagged) {
		return err
	}
	var sqlState interface{ SQLState() string }
	if errors.As(err, &sqlState) {
		code := sqlState.SQLState()
		switch {
		case strings.HasPrefix(code, "53"):
			return Limit(time.Second, err)
		case strings.HasPrefix(code, "08"), code == "40001", code == "40P01", code == "57P01", code == "57P02", code == "57P03":
			return New(TransientUpstream, err)
		}
	}
	var netErr net.Error
	if errors.Is(err, context.DeadlineExceeded) || errors.As(err, &netErr) && netErr.Timeout() ||
		errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, net.ErrClosed) || errors.Is(err, driver.ErrBadConn) ||
		errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.EPIPE) || errors.Is(err, syscall.ENETUNREACH) || errors.Is(err, syscall.EHOSTUNREACH) {
		return New(TransientUpstream, err)
	}
	return err
}

// CanRetry applies to replay-safe operations under an active caller context.
// The caller separately fences already visible output, usage and effects.
func CanRetry(err error) bool {
	f := Classify(err)
	return f != nil && f.Category() == TransientUpstream
}

// WaitForAlternate bounds exponential backoff between explicitly configured
// alternatives. The first retry is numbered zero. Cancellation stops the wait.
func WaitForAlternate(ctx context.Context, retry int) error {
	delay := 20 * time.Millisecond << min(max(retry, 0), 4)
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return ctx.Err()
	}
}

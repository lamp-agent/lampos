package fault_test

import (
	"context"
	"crypto/x509"
	"errors"
	"io"
	"net/url"
	"syscall"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/pkg/fault"
)

type databaseFailure string

func (e databaseFailure) Error() string    { return "private driver diagnostics" }
func (e databaseFailure) SQLState() string { return string(e) }

func TestUpstreamRecoveryNeedsReplayableCause(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want fault.Category
	}{
		{databaseFailure("08006"), fault.TransientUpstream},
		{databaseFailure("40001"), fault.TransientUpstream},
		{databaseFailure("53300"), fault.CapacityExhausted},
		{databaseFailure("23505"), fault.InternalInvariant},
		{&url.Error{Op: "read", URL: "private", Err: syscall.ECONNRESET}, fault.TransientUpstream},
		{&url.Error{Op: "read", URL: "private", Err: x509.UnknownAuthorityError{}}, fault.InternalInvariant},
		{io.ErrUnexpectedEOF, fault.TransientUpstream},
		{fault.Limit(time.Minute, io.EOF), fault.CapacityExhausted},
	} {
		err := fault.Transport(tc.err)
		if f := fault.Classify(err); f.Category() != tc.want || !errors.Is(err, tc.err) || fault.CanRetry(err) != (tc.want == fault.TransientUpstream) {
			t.Errorf("classification %T = %v", tc.err, f.Category())
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := fault.WaitForAlternate(ctx, 100); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

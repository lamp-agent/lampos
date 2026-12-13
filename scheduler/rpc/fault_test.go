package rpc_test

import (
	"context"
	"errors"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/pulse"
	"github.com/lamp-agent/lampos/api/pulse/client"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/scheduler/rpc"
)

type fixtureVerifier struct{}

func (fixtureVerifier) VerifyWorkload(string, ...string) (string, error) {
	return identity.Gateway, nil
}

type failedControl struct {
	pulse.Control
	cause error
}

func (c failedControl) Get(context.Context, pulse.Caller, string) (pulse.Trigger, error) {
	return pulse.Trigger{}, c.cause
}

func TestFailureSurvivesSchedulerRPC(t *testing.T) {
	caller := pulse.Caller{Owner: api.Scope{TenantID: "tenant", UserID: "user"}}
	for _, tc := range []struct {
		cause    error
		category fault.Category
		delay    int64
	}{
		{pulse.ErrBufferFull, fault.CapacityExhausted, 1},
		{fault.Limit(17*time.Second, nil), fault.CapacityExhausted, 17},
		{fault.New(fault.TransientUpstream, nil), fault.TransientUpstream, 0},
		{errors.New("private database error"), fault.InternalInvariant, 0},
	} {
		server := httptest.NewServer(rpc.NewHandler(failedControl{cause: tc.cause}, fixtureVerifier{}))
		c, err := client.New(server.URL, func() (string, error) { return "fixture", nil }, server.Client().Transport)
		if err != nil {
			t.Fatal(err)
		}
		_, err = c.Get(t.Context(), caller, "trigger")
		server.Close()
		f := fault.Classify(err)
		if f == nil || f.Category() != tc.category || f.Envelope("").RetryAfterSeconds != tc.delay ||
			errors.Is(err, pulse.ErrBufferFull) != errors.Is(tc.cause, pulse.ErrBufferFull) {
			t.Errorf("expected %s delay=%d, received %v", tc.category, tc.delay, f)
		}
	}
}

func TestPendingEventsConflictSurvivesRPC(t *testing.T) {
	server := httptest.NewServer(rpc.NewHandler(failedControl{cause: pulse.ErrPendingEvents}, fixtureVerifier{}))
	defer server.Close()
	c, err := client.New(server.URL, func() (string, error) { return "fixture", nil }, server.Client().Transport)
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.Get(t.Context(), pulse.Caller{Owner: api.Scope{TenantID: "tenant", UserID: "user"}}, "trigger")
	if !errors.Is(err, pulse.ErrPendingEvents) || !errors.Is(err, api.ErrConflict) {
		t.Errorf("RPC lost pending event conflict: %v", err)
	}
}

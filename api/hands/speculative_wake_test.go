package hands

import (
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/lamp-agent/lampos/api"
)

func TestSpeculativeWakeRejectsUnscopedAndUnboundedRequests(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	c, err := NewClient(server.URL, "fixture", server.Client())
	if err != nil {
		t.Fatal(err)
	}
	owner := api.Scope{TenantID: "one", UserID: "owner"}
	q := SpeculativeWakeRequest{SessionID: "primary", AgentID: api.DefaultAgentID, AgentVersion: 1, HoldMS: 1}
	for _, value := range []int64{-1, 0, MaxSpeculativeHoldTTL.Milliseconds() + 1, math.MaxInt64} {
		q.HoldMS = value
		if ok, err := c.WakeSpeculatively(t.Context(), owner, q); ok || !errors.Is(err, api.ErrInvalid) {
			t.Errorf("invalid hold %d, accepted=%v err=%v", value, ok, err)
		}
	}
	for _, ms := range []int64{MinSpeculativeHoldTTL.Milliseconds(), DefaultSpeculativeHoldTTL.Milliseconds(), MaxSpeculativeHoldTTL.Milliseconds()} {
		q.HoldMS = ms
		if ok, err := c.WakeSpeculatively(t.Context(), owner, q); ok || !errors.Is(err, api.ErrForbidden) {
			t.Errorf("unsigned request, accepted=%v err=%v", ok, err)
		}
	}
	if requests.Load() != 0 {
		t.Fatal("invalid wake reached the host")
	}
}

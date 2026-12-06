package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/computer/guestd"
)

func TestGuestCancelReconcilesLostStartAndCancelResponsesOnSameInstance(t *testing.T) {
	q := guestd.ExecRequest{Key: "submitted", AgentID: api.DefaultAgentID, AgentVersion: 1, SessionID: "session", Argv: []string{"pwd"}, TimeoutMS: 3000}
	for _, ownerCancel := range []bool{false, true} {
		t.Run(map[bool]string{false: "runtime-disconnect", true: "owner-cancel"}[ownerCancel], func(t *testing.T) {
			ctx, interrupt := context.WithCancelCause(t.Context())
			defer interrupt(nil)
			accepted := make(chan struct{})
			var cancelRPCs atomic.Int32
			srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("X-Lamp-Instance") != "original-guest" || r.Header.Get("Authorization") != "Bearer "+strings.Repeat("z", 40) {
					http.Error(w, "unbound", 403)
					return
				}
				switch r.URL.Path {
				case "/v1/jobs":
					close(accepted)
					<-r.Context().Done() // execution was admitted, start acknowledgement was lost
				case "/v1/jobs/cancel":
					var req guestd.CancelJobRequest
					if json.NewDecoder(r.Body).Decode(&req) != nil || req.ID != guestd.JobID(q.Key) || req.RequestHash != guestd.JobRequestHash(q) {
						http.Error(w, "wrong command", 409)
						return
					}
					if cancelRPCs.Add(1) == 1 {
						http.Error(w, "response lost", 503)
						return
					}
					_ = json.NewEncoder(w).Encode(guestd.JobReceipt{ID: req.ID, RequestHash: req.RequestHash, Status: "CANCELED"})
				default:
					http.NotFound(w, r)
				}
			}))
			protocols := new(http.Protocols)
			protocols.SetUnencryptedHTTP2(true)
			srv.Config.Protocols = protocols
			srv.Start()
			defer srv.Close()
			nodes := testGuests{addr: srv.Listener.Addr().String()}
			c, err := nodes.client("original-guest")
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			done := make(chan error, 1)
			go func() { _, err := execGuest(ctx, c, q); done <- err }()
			select {
			case <-accepted:
			case <-time.After(3 * time.Second):
				t.Fatal("start was never admitted")
			}
			cause := context.Canceled
			if ownerCancel {
				cause = api.ErrRunCanceled
			}
			interrupt(cause)
			select {
			case err := <-done:
				if ownerCancel && (!errors.Is(err, api.ErrRunCanceled) || cancelRPCs.Load() != 2) {
					t.Fatal("cancellation not confirmed", err, cancelRPCs.Load())
				}
				if !ownerCancel && (errors.Is(err, api.ErrRunCanceled) || cancelRPCs.Load() != 0) {
					t.Fatal("runtime disconnect canceled durable job", err)
				}
			case <-time.After(4 * time.Second):
				t.Fatal("cancel never reconciled")
			}
		})
	}
}

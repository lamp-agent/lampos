package gateway

import (
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/admission"
)

func TestStreamAdmissionSharesAuthenticatedTenantAcrossProtocols(t *testing.T) {
	gate, err := admission.NewStreamGate(admission.StreamLimits{Process: 4, Tenant: 1, Owner: 4})
	if err != nil {
		t.Fatal(err)
	}
	o := api.Scope{TenantID: "museum", UserID: "guest"}
	const bearer = "bounded-stream-owner"
	repo := store.NewMemory()
	s := &service{roles: Roles{Gateway: true, Realtime: true, Harness: true}, repo: repo, runs: repo, streams: gate,
		kernel: &engine.DynamicHarness{}, access: &access{keys: []credentials{{o, sha256.Sum256([]byte(bearer))}}, signingKey: []byte("stream-fixture-signing-key-with-32-bytes")}}
	_, primary, err := repo.EnsureDot(t.Context(), o)
	if err != nil {
		t.Fatal(err)
	}
	h := s.handler(func() bool { return true })
	mediaID := newUUID()
	ticket, err := s.access.issue(callTicket{Owner: o, CallID: mediaID, SessionID: primary.ID, Expires: time.Now().Add(time.Minute).Unix()})
	if err != nil {
		t.Fatal(err)
	}
	lease, err := gate.Acquire(api.Scope{TenantID: o.TenantID, UserID: "another"}, admission.MediaStream)
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Release()
	for _, p := range []string{agentAPIPrefix + "/mission-control/stream", agentAPIPrefix + "/sessions/" + primary.ID + "/stream", "/v1/realtime/calls/" + mediaID} {
		req := httptest.NewRequest("GET", p, nil)
		if p == "/v1/realtime/calls/"+mediaID {
			req.Header.Set("Sec-WebSocket-Protocol", callProtocol+", "+ticketPrefix+ticket)
		} else {
			req.Header.Set("Authorization", "Bearer "+bearer)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		var body struct{ Code string }
		if w.Code != http.StatusTooManyRequests || w.Header().Get("Retry-After") == "" || json.Unmarshal(w.Body.Bytes(), &body) != nil || body.Code != "quota_exceeded" {
			t.Fatalf("%s %d %s", p, w.Code, w.Body)
		}
	}
}

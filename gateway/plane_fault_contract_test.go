package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/providers"
)

type failingPlaneChat struct {
	providers.Loopback
	cause error
}

func (p failingPlaneChat) Stream(_ context.Context, _ providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	if err := emit(providers.ChatDelta{Text: "partial"}); err != nil {
		return err
	}
	return p.cause
}

// Inject a failure at the model boundary of a real TurnDriver, cross the
// signed runtime hop and inspect the public HTTP and SSE representations.
func TestFaultContractAcrossSignedTurn(t *testing.T) {
	owner := api.Scope{TenantID: "plane-fixture", UserID: "visitor"}
	origin := time.Now()
	keys, err := identity.NewDevelopmentAuthoritiesWithClock(func() time.Time { return origin.Add(time.Since(origin)) })
	if err != nil {
		t.Fatal(err)
	}
	const secret = "private SQL fixture at 192.0.2.8"
	internal := errors.New(secret)
	for _, row := range []struct {
		category  fault.Category
		cause     error
		status    int
		code      string
		retryable bool
	}{
		{fault.CognitiveRecoverable, fault.New(fault.CognitiveRecoverable, internal), 422, "tool_input_invalid", false},
		{fault.TransientUpstream, fault.New(fault.TransientUpstream, internal), 503, "upstream_unavailable", true},
		{fault.CapacityExhausted, fault.Limit(4*time.Second, internal), 429, "quota_exceeded", false},
		{fault.PolicyViolation, fault.New(fault.PolicyViolation, internal), 403, "forbidden", false},
		{fault.ClientInvalid, fault.InvalidField("text", 422, internal), 422, "invalid_request", false},
		{fault.InternalInvariant, internal, 500, "internal_error", false},
	} {
		t.Run(string(row.category), func(t *testing.T) {
			db := store.NewMemory()
			_, session, err := db.EnsureDot(t.Context(), owner)
			if err != nil {
				t.Fatal(err)
			}
			kernel, err := engine.New(engine.Config{Store: db, Agents: db.AgentRegistry(),
				Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
					return failingPlaneChat{cause: row.cause}, nil
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(kernel.Close)
			runtime := &service{roles: Roles{Harness: true}, repo: db, agents: db.AgentRegistry(), kernel: kernel, runtimeAuthority: keys[identity.Runtime]}
			backend := httptest.NewServer(runtime.handler(func() bool { return true }))
			t.Cleanup(backend.Close)
			brain, err := newBrainClient(backend.URL, "", keys[identity.Gateway])
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(brain.client.CloseIdleConnections)
			const token = "plane-fixture-token"
			edge := service{roles: Roles{Gateway: true}, brain: brain, access: &access{keys: []credentials{{owner: owner, digest: sha256.Sum256([]byte(token))}}}}
			front := edge.handler(func() bool { return true })
			path := "/v1/sessions/" + session.ID + "/turns"
			for _, accept := range []string{"application/json", "text/event-stream"} {
				t.Run(accept, func(t *testing.T) {
					status := row.status
					if accept == "text/event-stream" {
						status = http.StatusOK
					}
					res := requestAPI(t, front, http.MethodPost, path, token, "{\"text\":\"check\"}", accept, status)
					data := res.Body.String()
					if strings.Contains(data, secret) || strings.Contains(data, "192.0.2.8") {
						t.Fatal("internal detail reached public response")
					}
					if accept == "text/event-stream" {
						if !strings.Contains(data, "event: turn.started\n") {
							t.Fatal("stream never started")
						}
						_, data, _ = strings.Cut(data, "event: turn.failed\ndata: ")
					}
					var got fault.Envelope
					if err := json.Unmarshal([]byte(data), &got); err != nil {
						t.Fatal("missing public failure", err)
					}
					expectedMessage := fault.Classify(row.cause).Envelope("").Message
					if got.Category != row.category || got.Code != row.code || got.Retryable != row.retryable || got.Message == "" || got.Message != expectedMessage {
						t.Fatalf("wrong fault projection: %+v", got)
					}
					trace, err := hex.DecodeString(got.TraceID)
					if err != nil || len(trace) != 16 || got.TraceID != res.Header().Get("X-Lamp-Trace-Id") {
						t.Fatal("missing or inconsistent diagnostic trace")
					}
					if row.category == fault.ClientInvalid && got.Field != "text" {
						t.Fatal("lost invalid field on split runtime")
					}
					if row.category == fault.CapacityExhausted && (got.RetryAfterSeconds != 4 || accept == "application/json" && res.Header().Get("Retry-After") != "4") {
						t.Fatal("lost quota retry horizon")
					}
				})
			}
		})
	}
}

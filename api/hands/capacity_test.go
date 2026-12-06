package hands_test

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
)

func TestCapacityReceiptCarriesRetryDeadline(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Retry-After", "13")
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer server.Close()
	client, err := hands.NewClient(server.URL, "fixture", server.Client())
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.Desktop(t.Context(), api.Scope{TenantID: "tenant", UserID: "owner"}, hands.DesktopRequest{
		AgentID: "operator", AgentVersion: 1, SessionID: "task", Action: "status",
	})
	var status hands.StatusError
	if !errors.As(err, &status) || status.Temporary() || status.RetryDelay() != 13*time.Second || !errors.Is(err, api.ErrQuotaExceeded) {
		t.Fatalf("incorrect capacity receipt: %v", err)
	}
}

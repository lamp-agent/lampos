package main

import (
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/lamp-agent/lampos/pkg/fault"
)

func TestOccupiedWorkerReportsCapacityBeforeUpgrade(t *testing.T) {
	const token = "credential-for-this-test"
	b := &bridge{tokenHash: sha256.Sum256([]byte(token)), owner: "owner", slots: make(chan struct{}, 1)}
	b.slots <- struct{}{}
	r := httptest.NewRequest(http.MethodGet, "/mcp/stdio", nil)
	r.Header.Set("Authorization", "Bearer "+token)
	r.Header.Set("X-Lamp-MCP-Owner", b.owner)
	w := httptest.NewRecorder()
	b.ServeHTTP(w, r)
	var e fault.Envelope
	if err := json.Unmarshal(w.Body.Bytes(), &e); err != nil {
		t.Fatal(err)
	}
	if w.Code != http.StatusTooManyRequests || w.Header().Get("Retry-After") != "1" || e.Category != fault.CapacityExhausted || e.Retryable || e.TraceID == "" {
		t.Fatalf("occupied worker response %d %+v", w.Code, e)
	}
}

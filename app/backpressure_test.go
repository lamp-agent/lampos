package app

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lamp-agent/lampos/internal/streamtest"
)

func TestPresentationSSEStalledSubscribers(t *testing.T) {
	var streams atomic.Int32
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Lamp-Authorization-TTL-Ms", "unbounded")
		if strings.HasSuffix(r.URL.Path, "/stream") {
			streams.Add(1)
			w.Header().Set("Content-Type", "text/event-stream")
			_ = http.NewResponseController(w).Flush()
			<-r.Context().Done()
			return
		}
		writeJSON(w, map[string]any{"id": "session", "viewer": map[string]string{"user_id": "user", "tenant_id": "tenant"}})
	}))
	defer gateway.Close()
	a, err := Open(t.Context(), Config{GatewayURL: gateway.URL, ViewDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	key := scopeKey("tenant", "user", "session")
	streamtest.Fanout(t, a, "/bff/v1/sessions/session/stream", "ui.text.delta", 0, func() {
		if got := streams.Load(); got != 1 {
			t.Fatalf("55 admitted browsers opened %d upstream subscriptions", got)
		}
		// Publish one burst to the same transactional view journal that
		// projection and async enrichment workers write to.
		_, err := a.store.update(t.Context(), key, func(s *checkpoint) ([]UIEvent, bool, error) {
			events := make([]UIEvent, streamtest.Deltas)
			for i := range events {
				events[i] = uiEvent("session", "run", "ui.text.delta", map[string]any{"text": fmt.Sprintf("delta-%04d-%s", i+1, strings.Repeat("x", 256))})
			}
			s.Source = streamtest.Deltas
			return events, true, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		a.notify(key)
	})
}

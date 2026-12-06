package app

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/app/enrichers"
	"github.com/lamp-agent/lampos/app/stream"
)

type orderCard struct{}

func (orderCard) Enrich(_ context.Context, t stream.ParsedTag, s enrichers.SessionContext) (*enrichers.UICardPayload, error) {
	return &enrichers.UICardPayload{ComponentType: "business", Props: map[string]any{"order": t.Ref, "user": s.UserID}}, nil
}

func TestConfiguredCardAndPresentationPrompt(t *testing.T) {
	const format = "Use the order card for authorized orders."
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Format string `json:"response_directives"`
		}
		if json.NewDecoder(r.Body).Decode(&req) != nil || req.Format != format {
			t.Errorf("unexpected presentation directive: %q", req.Format)
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	defer up.Close()
	srv, err := Open(t.Context(), Config{GatewayURL: up.URL, ViewDir: t.TempDir(), ResponseDirectives: format,
		RegisterCards: func(r *enrichers.Registry) error { return r.Register("card:order", orderCard{}, 1, time.Second) },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	req := httptest.NewRequest("POST", "/bff/v1/sessions/s/messages", strings.NewReader(`{"text":"show my order","response_directives":"unexpected"}`))
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatal(rec.Code)
	}
	card, err := srv.cards.Enrich(t.Context(), stream.ParsedTag{Kind: "card", Type: "order", Ref: "order_1"},
		enrichers.SessionContext{TenantID: "tenant", UserID: "user", SessionID: "s", RunID: "r", Authorization: "Bearer test"})
	if err != nil || card.Props["order"] != "order_1" || card.Props["user"] != "user" {
		t.Fatalf("custom card: %+v, %v", card, err)
	}
}

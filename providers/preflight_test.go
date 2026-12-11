package providers

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestPreflightUsesModelCatalogWithoutInference(t *testing.T) {
	var requests int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		if r.Method != "GET" || r.URL.Path != "/v1/models" || r.Header.Get("Authorization") != "Bearer fixture" {
			t.Error("unexpected probe")
		}
		_, _ = w.Write([]byte(`{"data":[{"id":"available"}]}`))
	}))
	defer srv.Close()
	e := Endpoint{Protocol: "openai-chat", BaseURL: srv.URL + "/v1", APIKeyEnv: "TEST_KEY", Model: "available", Timeout: time.Second, MaxConcurrency: 1}
	key := func(string) string { return "fixture" }
	if err := ProbeEndpoint(t.Context(), e, key, srv.Client()); err != nil {
		t.Fatal(err)
	}
	e.Model = "missing"
	if err := ProbeEndpoint(t.Context(), e, key, srv.Client()); err == nil {
		t.Fatal("accepted unavailable model")
	}
	if err := ProbeEndpoint(context.Background(), e, func(string) string { return "" }, srv.Client()); err == nil || requests != 2 {
		t.Fatal("empty credential made a request")
	}
}

func TestGeminiLivePreflightChecksWebSocketTransport(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("Gemini Live transport probe issued an HTTP request")
	}))
	defer srv.Close()
	for _, protocol := range []string{"gemini-live", "gemini_live"} {
		e := Endpoint{Protocol: protocol, BaseURL: "ws" + strings.TrimPrefix(srv.URL, "http"), Model: "live", Timeout: time.Second, MaxConcurrency: 1, APIKeyEnv: "TEST_KEY"}
		if mode := EndpointProbeMode(e); mode != "transport" {
			t.Fatalf("%s probe mode = %s", protocol, mode)
		}
		if err := ProbeEndpoint(t.Context(), e, func(string) string { return "fixture" }, srv.Client()); err != nil {
			t.Fatal(err)
		}
	}
}

func TestPreflightNeverFollowsModelRedirect(t *testing.T) {
	receiver := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("followed redirect") }))
	defer receiver.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, receiver.URL, 307) }))
	defer srv.Close()
	e := Endpoint{Protocol: "openai-chat", BaseURL: srv.URL, Model: "available", Timeout: time.Second, MaxConcurrency: 1}
	if err := ProbeEndpoint(t.Context(), e, func(string) string { return "" }, nil); err == nil {
		t.Fatal("accepted redirect")
	}
}

func TestNativeModelPreflightUsesAuthenticatedMetadata(t *testing.T) {
	for _, tc := range []struct {
		protocol, base, model, path, header, value, response string
	}{
		{"anthropic-messages", "/proxy", "alias", "/proxy/v1/models/alias", "X-Api-Key", "fixture", `{"id":"versioned-model"}`},
		{"google-gemini", "/proxy/v1beta/", "models/chat", "/proxy/v1beta/models/chat", "X-Goog-Api-Key", "fixture", `{"name":"models/chat"}`},
		{"gemini-embeddings", "", "vector", "/v1beta/models/vector", "X-Goog-Api-Key", "fixture", `{"name":"models/vector"}`},
		{"openai-responses", "/v1", "chat", "/v1/models/chat", "Authorization", "Bearer fixture", `{"id":"chat"}`},
	} {
		t.Run(tc.protocol, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || r.URL.Path != tc.path || r.URL.RawQuery != "" || r.Header.Get(tc.header) != tc.value {
					t.Error("unexpected native model probe")
				}
				if tc.protocol == "anthropic-messages" && r.Header.Get("Anthropic-Version") != "2023-06-01" {
					t.Error("missing Anthropic API version")
				}
				_, _ = w.Write([]byte(tc.response))
			}))
			defer srv.Close()
			e := Endpoint{Protocol: tc.protocol, BaseURL: srv.URL + tc.base, Model: tc.model, APIKeyEnv: "TEST_KEY", Timeout: time.Second, MaxConcurrency: 1}
			if err := ProbeEndpoint(t.Context(), e, func(string) string { return "fixture" }, srv.Client()); err != nil {
				t.Fatal(err)
			}
		})
	}
}

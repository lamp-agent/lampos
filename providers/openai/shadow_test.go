package openai

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/providers/internal/model"
)

func TestDirectRemoteModelsRejectShadowBeforeCredentialsAndTransport(t *testing.T) {
	var requests, credentials atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { requests.Add(1) }))
	defer target.Close()
	key := func(string) string { credentials.Add(1); return "fixture-key" }
	c, err := traffic.ForOwner("drill_models", "drill_user")
	if err != nil {
		t.Fatal(err)
	}
	ctx, err := traffic.WithContext(t.Context(), c)
	if err != nil {
		t.Fatal(err)
	}
	e := model.Endpoint{Protocol: "openai-chat", Model: "fixture", Timeout: time.Second, MaxConcurrency: 1, BaseURL: target.URL + "/v1", APIKeyEnv: "TEST_MODEL_KEY"}
	chat, err := New(e, target.Client(), key)
	if err != nil {
		t.Fatal(err)
	}
	_, err = chat.Complete(ctx, model.ChatRequest{Messages: []model.Message{{Role: api.User, Parts: []model.Part{{Text: "fixture"}}}}})
	if !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("chat=%v", err)
	}
	e.Protocol = "openai-embeddings"
	embedding, err := New(e, target.Client(), key)
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = embedding.Embed(ctx, []string{"fixture"})
	if !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("embedding=%v", err)
	}
	e.Protocol, e.BaseURL = "openai-realtime", strings.Replace(target.URL, "http", "ws", 1)+"/v1"
	realtime, err := NewRealtime(e, target.Client(), key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = realtime.Open(ctx, model.RealtimeOptions{}); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("realtime=%v", err)
	}
	if requests.Load() != 0 || credentials.Load() != 0 {
		t.Fatalf("live requests=%d credential reads=%d", requests.Load(), credentials.Load())
	}
}

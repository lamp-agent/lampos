package openai

import (
	"net/http"
	"net/http/cookiejar"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/providers/internal/model"
)

func TestConfiguredEndpointsRetainTransportAndOrigin(t *testing.T) {
	jar, err := cookiejar.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	base := &http.Client{Jar: jar, Timeout: time.Second, Transport: http.DefaultTransport}
	ep := model.Endpoint{Protocol: "openai-chat", Model: "fixture", Timeout: time.Second, MaxConcurrency: 1, BaseURL: "https://models.example/v1"}
	chat, err := New(ep, base, nil)
	if err != nil {
		t.Fatal(err)
	}
	ep.Protocol, ep.BaseURL = "openai-realtime", "wss://calls.example/v1"
	calls, err := NewRealtime(ep, base, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []*http.Client{chat.http, calls.http} {
		if c.Jar != nil || c.Transport != base.Transport || c.Timeout != base.Timeout || c.CheckRedirect == nil || c.CheckRedirect(nil, nil) != http.ErrUseLastResponse {
			t.Fatal("provider client must use the selected transport, preserve its deadline and keep all requests on the configured endpoint")
		}
	}
	if base.Jar != jar || base.CheckRedirect != nil {
		t.Fatal("provider mutated a shared client")
	}
}

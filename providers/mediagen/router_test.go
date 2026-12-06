package mediagen

import (
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/providers"
)

func TestMediaRolesAndPinnedVideoRoutes(t *testing.T) {
	mock := providers.Endpoint{Protocol: "media-mock", Model: "fixture", Timeout: time.Second, MaxConcurrency: 1}
	remote := mock
	remote.Protocol, remote.BaseURL, remote.APIKeyEnv = "async-video", "https://api.example/v1", "TEST_KEY"
	chat := mock
	chat.Protocol = "loopback"
	cfg := providers.Config{Endpoints: map[string]providers.Endpoint{"text": chat, "mock": mock, "render": remote}, Routes: map[providers.Role][]string{}}
	for _, r := range []providers.Role{providers.DotChat, providers.DotRealtime, providers.Compactor, providers.Worker, providers.Judge} {
		cfg.Routes[r] = []string{"text"}
	}
	cfg.Routes[providers.MediaVideo] = []string{"render", "mock"}
	cfg.Routes[providers.MediaImage] = []string{"mock"}
	if _, err := NewRouter(cfg, nil, nil); err == nil {
		t.Fatal("unattested video endpoint accepted")
	}
	remote.MediaIdempotent = true
	cfg.Endpoints["render"] = remote
	token := ""
	r, err := NewRouter(cfg, nil, func(string) string { return token })
	if err != nil {
		t.Fatal(err)
	}
	name, _, err := r.Resolve("video")
	if name != "mock" || err != nil {
		t.Fatal("pre-dispatch credential fallback", name, err)
	}
	token = "configured"
	name, p, err := r.Resolve("video")
	if name != "render" || err != nil {
		t.Fatal("configured primary", name, err)
	}
	if pin, err := r.Video("render"); err != nil || pin != p {
		t.Fatal("lost original endpoint", err)
	}
	if _, err := r.Video("text"); !errors.Is(err, providers.ErrUnavailable) {
		t.Fatal("unexpected pinned provider", err)
	}
	if _, _, err := r.Resolve("audio"); !errors.Is(err, providers.ErrUnavailable) {
		t.Fatal("unconfigured audio role", err)
	}
	cfg.Routes[providers.MediaImage] = []string{"text"}
	if _, err := NewRouter(cfg, nil, nil); err == nil {
		t.Fatal("chat loopback accepted for image generation")
	}
	for _, url := range []string{"http://cdn.example", "https://*.example", "https://cdn.example/path", "https://user@cdn.example", "https://cdn.example?signature=secret"} {
		remote.MediaDownloadOrigins = []string{url}
		if err := remote.Validate(); err == nil {
			t.Fatal("unsafe asset origin", url)
		}
	}
}

package providers

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/providers/internal/model"
)

// EndpointProbeMode describes the read-only check used by ProbeEndpoint.
func EndpointProbeMode(e Endpoint) string {
	if e.Protocol == "rerank" || e.Protocol == "async-video" || e.Protocol == "gemini-live" || e.Protocol == "gemini_live" ||
		isGemini(e.Protocol) && strings.HasSuffix(strings.TrimRight(e.BaseURL, "/"), "/publishers/google") {
		return "transport"
	}
	if isGemini(e.Protocol) || e.Protocol == "anthropic" || e.Protocol == "anthropic-messages" || e.Protocol == "openai-responses" {
		return "model-metadata"
	}
	return "model-catalog"
}

// ProbeEndpoint checks the configured model catalog or, for protocols with no
// catalog operation, the endpoint transport. It never submits a model turn.
func ProbeEndpoint(ctx context.Context, e Endpoint, getenv func(string) string, client *http.Client) error {
	if err := model.RequireLiveEndpoint(ctx); err != nil {
		return err
	}
	if err := e.Validate(); err != nil {
		return err
	}
	base := e.BaseURL
	if base == "" && (e.Protocol == "gemini-live" || e.Protocol == "gemini_live") {
		base = model.DefaultGeminiLiveOrigin
	}
	u, err := url.Parse(base)
	if err != nil || u.Host == "" {
		return errors.New("model endpoint has no remote address")
	}
	var key string
	if e.APIKeyEnv != "" {
		if getenv == nil {
			getenv = os.Getenv
		}
		key = getenv(e.APIKeyEnv)
		if key == "" {
			return errors.New("model endpoint credential unavailable")
		}
	}
	mode := EndpointProbeMode(e)
	if mode == "transport" {
		return probeModelTransport(ctx, u)
	}
	if u.Scheme == "ws" || u.Scheme == "wss" {
		if u.Scheme == "ws" {
			u.Scheme = "http"
		} else {
			u.Scheme = "https"
		}
		u.Path = strings.TrimSuffix(strings.TrimRight(u.Path, "/"), "/realtime")
	}
	var version, keyHeader, wantName string
	wantName = e.Model
	switch e.Protocol {
	case "anthropic", "anthropic-messages":
		version, keyHeader = "v1", "x-api-key"
	case "gemini", "google-gemini", "gemini-embeddings":
		version, keyHeader = "v1beta", "x-goog-api-key"
		wantName = strings.TrimPrefix(wantName, "models/")
	case "openai-responses", "ollama":
		version = "v1"
	}
	if version != "" {
		u, err = model.VersionedURL(e.BaseURL, version)
		if err != nil {
			return errors.New("invalid model metadata address")
		}
	}
	u = u.JoinPath("models")
	metadata := mode == "model-metadata"
	if metadata {
		u = u.JoinPath(url.PathEscape(wantName))
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return errors.New("invalid model catalog address")
	}
	if key != "" {
		if keyHeader == "" {
			keyHeader, key = "Authorization", "Bearer "+key
		}
		req.Header.Set(keyHeader, key)
	}
	if e.Protocol == "anthropic" || e.Protocol == "anthropic-messages" {
		req.Header.Set("anthropic-version", "2023-06-01")
	}
	res, err := model.EndpointClient(client).Do(req)
	if err != nil {
		return errors.New("model catalog unavailable")
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return errors.New("model catalog rejected probe")
	}
	const maxCatalog = 4 << 20
	raw, err := io.ReadAll(io.LimitReader(res.Body, maxCatalog+1))
	if err != nil || len(raw) > maxCatalog {
		return errors.New("invalid model catalog")
	}
	if metadata {
		var item struct {
			ID   string `json:"id"`
			Name string `json:"name"`
		}
		if json.Unmarshal(raw, &item) != nil || item.ID == "" && item.Name == "" {
			return errors.New("invalid model metadata")
		}
		// A successful lookup may resolve an alias to the provider's canonical ID.
		return nil
	}
	var list struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if json.Unmarshal(raw, &list) != nil {
		return errors.New("invalid model catalog")
	}
	for _, m := range list.Data {
		if m.ID == e.Model {
			return nil
		}
	}
	return errors.New("configured model missing from catalog")
}

func isGemini(protocol string) bool {
	return protocol == "gemini" || protocol == "google-gemini" || protocol == "gemini-embeddings"
}

func probeModelTransport(ctx context.Context, u *url.URL) error {
	secure := u.Scheme == "https" || u.Scheme == "wss"
	port := u.Port()
	if port == "" {
		if secure {
			port = "443"
		} else {
			port = "80"
		}
	}
	addr := net.JoinHostPort(u.Hostname(), port)
	d := &net.Dialer{Timeout: 3 * time.Second}
	var conn net.Conn
	var err error
	if secure {
		td := tls.Dialer{NetDialer: d, Config: &tls.Config{MinVersion: tls.VersionTLS12, ServerName: u.Hostname()}}
		conn, err = td.DialContext(ctx, "tcp", addr)
	} else {
		conn, err = d.DialContext(ctx, "tcp", addr)
	}
	if err != nil {
		return errors.New("model endpoint transport unavailable")
	}
	return conn.Close()
}

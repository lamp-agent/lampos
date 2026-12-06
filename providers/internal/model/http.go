package model

import (
	"context"
	"net/http"
	"net/url"
	"strings"

	"github.com/lamp-agent/lampos/api/traffic"
)

// VersionedURL preserves a configured proxy prefix and adds a missing API version.
func VersionedURL(base, version string) (*url.URL, error) {
	u, err := url.Parse(base)
	if err != nil {
		return nil, err
	}
	if !strings.HasSuffix(strings.TrimRight(u.Path, "/"), "/"+version) {
		u = u.JoinPath(version)
	}
	return u, nil
}

// RequireLiveEndpoint fences the actual network adapter, including clients
// constructed directly by a service rather than through the role router.
func RequireLiveEndpoint(ctx context.Context) error {
	if c, ok := traffic.FromContext(ctx); ok && c.Class == traffic.DrillShadow {
		return traffic.ErrChaosOnRealUserForbidden
	}
	return nil
}

// EndpointClient binds model payloads and credentials to the endpoint selected
// by the registry. The caller can share a transport across endpoints.
func EndpointClient(client *http.Client) *http.Client {
	if client == nil {
		client = http.DefaultClient
	}
	return &http.Client{
		Transport:     client.Transport,
		Timeout:       client.Timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

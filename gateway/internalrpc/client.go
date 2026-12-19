// Package internalrpc owns the authenticated transport and wire errors for
// the runtime control plane. Domain requests and authorization stay with callers.
package internalrpc

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

// Prefix is versioned independently from the public REST API.
const Prefix = "/internal/lamp/runtime/v1/"

// MaxJSONBytes is the outer envelope limit. Individual methods apply their
// narrower bounds on ingress and when reading replies.
const MaxJSONBytes = 64 << 20

type Client struct {
	origin, token string
	authority     *identity.Authority
	http          *http.Client

	// MapFailure optionally restores domain-specific errors. Set before use.
	MapFailure func(Failure) error
}

func NewClient(origin, token string, authority *identity.Authority) (*Client, error) {
	u, err := url.Parse(origin)
	if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || strings.ContainsAny(origin, "?#") || (u.EscapedPath() != "" && u.EscapedPath() != "/") {
		return nil, errors.New("invalid runtime RPC origin")
	}
	if authority == nil && len(token) < 32 {
		return nil, errors.New("set LAMP_RUNTIME_TOKEN to at least 32 bytes")
	}
	transport := &http.Transport{
		Proxy:             http.ProxyFromEnvironment,
		DialContext:       (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		ForceAttemptHTTP2: true, MaxIdleConns: 100, MaxIdleConnsPerHost: 32,
		IdleConnTimeout: 90 * time.Second, TLSHandshakeTimeout: 10 * time.Second,
		ResponseHeaderTimeout: 30 * time.Second,
	}
	client := &http.Client{Transport: telemetry.Transport(transport), CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}
	return &Client{origin: strings.TrimSuffix(origin, "/"), token: token, http: client, authority: authority}, nil
}

// WithAuthority shares connections but signs as the given service role.
func (c Client) WithAuthority(authority *identity.Authority) *Client {
	c.authority = authority
	return &c
}

func (c *Client) HasAuthority() bool            { return c.authority != nil }
func (c *Client) HTTP() *http.Client            { return c.http }
func (c *Client) Endpoint(method string) string { return c.origin + Prefix + method }

func (c *Client) WorkloadToken() (string, error) {
	if c.authority != nil {
		return c.authority.MintWorkload(identity.Runtime)
	}
	if len(c.token) < 32 {
		return "", api.ErrForbidden
	}
	return c.token, nil
}

func VerifyCaller(r *http.Request, token string, authority *identity.Authority, callers ...string) bool {
	if authority == nil {
		return len(token) >= 32 && subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+token)) == 1
	}
	raw, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok {
		return false
	}
	_, err := authority.VerifyWorkload(raw, callers...)
	return err == nil
}

// NewRequest signs a fresh request for the runtime. It never copies inbound
// client headers, including cookies or the user's authorization header.
func (c *Client) NewRequest(ctx context.Context, method string, body io.Reader) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.Endpoint(method), body)
	if err != nil {
		return nil, err
	}
	token, err := c.WorkloadToken()
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	return req, nil
}

// Post sends the caller's typed request. The caller owns the response stream
// and its deadline on success.
func (c *Client) Post(ctx context.Context, method string, in any) (io.ReadCloser, error) {
	body, err := EncodeBounded(in, MaxJSONBytes)
	if err != nil {
		return nil, err
	}
	req, err := c.NewRequest(ctx, method, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("runtime RPC transport: %w", err)
	}
	if resp.StatusCode == http.StatusOK {
		return resp.Body, nil
	}
	defer resp.Body.Close()
	var problem Failure
	if err := DecodeBounded(resp.Body, &problem, 4096); err != nil || problem.Code == "" {
		return nil, errors.New("runtime returned invalid status")
	}
	problem.Status = resp.StatusCode
	if c.MapFailure != nil {
		return nil, c.MapFailure(problem)
	}
	return nil, problem
}

// DoJSON performs a unary call with a per-method response limit.
func (c *Client) DoJSON(ctx context.Context, method string, in, out any, limit int64) error {
	body, err := c.Post(ctx, method, in)
	if err != nil {
		return err
	}
	defer body.Close()
	return DecodeBounded(body, out, limit)
}

// DoJSON returns a typed response and discards any partial result on failure.
func DoJSON[T any](ctx context.Context, client *Client, method string, in any, limit int64) (T, error) {
	var out T
	if err := client.DoJSON(ctx, method, in, &out, limit); err != nil {
		var zero T
		return zero, err
	}
	return out, nil
}

// EncodeBounded checks the encoded wire size before sending any bytes.
func EncodeBounded(v any, limit int64) ([]byte, error) {
	data, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, api.ErrInvalid
	}
	return data, nil
}

// DecodeBounded accepts new reply fields during rolling upgrades. The byte
// limit covers the entire response, including any trailing whitespace.
func DecodeBounded(r io.Reader, dst any, limit int64) error {
	return decode(json.NewDecoder(http.MaxBytesReader(nil, io.NopCloser(r), limit)), dst)
}

// DecodeStrict reads one request from an already bounded reader.
func DecodeStrict(r io.Reader, dst any) error {
	d := json.NewDecoder(r)
	d.DisallowUnknownFields()
	return decode(d, dst)
}

func decode(d *json.Decoder, dst any) error {
	if err := d.Decode(dst); err != nil {
		return err
	}
	if err := d.Decode(new(struct{})); err != io.EOF {
		return api.ErrInvalid
	}
	return nil
}

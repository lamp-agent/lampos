// Package remote invokes deployment-approved business tools using their published
// HTTP or unary gRPC contract. It never derives a destination from tool arguments.
package remote

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"google.golang.org/grpc"
)

const maxWireBytes = 4 << 20

var (
	ErrCircuitOpen = fault.New(fault.TransientUpstream, api.ErrToolNotDispatched)
	ErrBusy        = fault.Limit(time.Second, api.ErrToolNotDispatched)
	errClosed      = fault.New(fault.TransientUpstream, api.ErrToolNotDispatched)
)

type Config struct {
	AllowedEndpoints []string
	// ResolveSecret receives a deployment-approved exact endpoint and a reference.
	ResolveSecret                                func(endpoint, ref string) (string, bool)
	MaxConcurrent, PerEndpoint, FailureThreshold int
	FailureWindow, Cooldown                      time.Duration
}

type Bridge struct {
	config    Config
	active    chan struct{}
	endpoints map[string]*endpoint
	client    *http.Client
	mu        sync.Mutex
	closed    bool
}

type endpoint struct {
	active  chan struct{}
	breaker circuit
	conn    *grpc.ClientConn // protected by Bridge.mu
	schema  methodCache
}

func New(cfg Config) (*Bridge, error) {
	if cfg.MaxConcurrent == 0 {
		cfg.MaxConcurrent = 64
	}
	if cfg.PerEndpoint == 0 {
		cfg.PerEndpoint = min(8, cfg.MaxConcurrent)
	}
	if cfg.FailureThreshold == 0 {
		cfg.FailureThreshold = 5
	}
	if cfg.FailureWindow == 0 {
		cfg.FailureWindow = 30 * time.Second
	}
	if cfg.Cooldown == 0 {
		cfg.Cooldown = 15 * time.Second
	}
	if cfg.MaxConcurrent < 1 || cfg.MaxConcurrent > 4096 || cfg.PerEndpoint < 1 || cfg.PerEndpoint > cfg.MaxConcurrent ||
		cfg.FailureThreshold < 1 || cfg.FailureThreshold > 1024 || cfg.FailureWindow <= 0 || cfg.Cooldown <= 0 || len(cfg.AllowedEndpoints) > 2048 {
		return nil, fmt.Errorf("%w: remote tool bounds", api.ErrInvalid)
	}
	transport := &http.Transport{
		DialContext:         (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		TLSClientConfig:     &tls.Config{MinVersion: tls.VersionTLS12},
		TLSHandshakeTimeout: 10 * time.Second, IdleConnTimeout: 90 * time.Second, ForceAttemptHTTP2: true,
		MaxConnsPerHost: cfg.MaxConcurrent, MaxIdleConns: cfg.MaxConcurrent, MaxResponseHeaderBytes: 64 << 10,
	}
	b := &Bridge{config: cfg, active: make(chan struct{}, cfg.MaxConcurrent), endpoints: make(map[string]*endpoint), client: &http.Client{
		Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
	for _, raw := range cfg.AllowedEndpoints {
		if err := validateEndpoint(raw); err != nil {
			return nil, err
		}
		if _, ok := b.endpoints[raw]; ok {
			return nil, fmt.Errorf("%w: duplicate remote endpoint", api.ErrInvalid)
		}
		b.endpoints[raw] = &endpoint{active: make(chan struct{}, cfg.PerEndpoint)}
	}
	return b, nil
}

func validateEndpoint(raw string) error {
	u, err := url.Parse(raw)
	bad := fmt.Errorf("%w: invalid remote tool endpoint", api.ErrInvalid)
	if err != nil || len(raw) > 2048 || u.Hostname() == "" || u.Opaque != "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || strings.ContainsAny(raw, "#\\%") || (u.Path != "" && u.Path != path.Clean(u.Path)) || u.String() != raw {
		return bad
	}
	switch u.Scheme {
	case "http", "https":
	case "grpc", "grpcs":
		if _, p, e := net.SplitHostPort(u.Host); e != nil || p == "" {
			return bad
		}
		if _, _, e := methodNames(u.Path); e != nil {
			return bad
		}
	default:
		return bad
	}
	if u.Scheme == "http" || u.Scheme == "grpc" {
		ip := net.ParseIP(u.Hostname())
		if u.Hostname() != "localhost" && (ip == nil || !ip.IsLoopback()) {
			return fmt.Errorf("%w: cleartext remote tools require loopback", api.ErrInvalid)
		}
	}
	return nil
}

// Endpoint is also the audience used for a method-scoped delegated passport.
func Endpoint(s api.RemoteToolSpec) (string, error) {
	raw := s.EndpointURL
	switch s.Type {
	case "HTTP_WEBHOOK":
		if !strings.HasPrefix(raw, "http://") && !strings.HasPrefix(raw, "https://") {
			return "", api.ErrInvalid
		}
	case "GRPC_DYNAMIC":
		scheme := "grpc"
		if s.TLSEnabled {
			scheme = "grpcs"
		}
		if s.GRPCTarget == "" || strings.ContainsAny(s.GRPCTarget, "/?#@\\") {
			return "", api.ErrInvalid
		}
		raw = scheme + "://" + s.GRPCTarget + "/" + strings.TrimPrefix(s.FullMethod, "/")
	default:
		return "", api.ErrInvalid
	}
	return raw, validateEndpoint(raw)
}

func (b *Bridge) Allows(s api.RemoteToolSpec) bool {
	raw, err := Endpoint(s)
	_, ok := b.endpoints[raw]
	return err == nil && ok
}

// Invoke attaches the already fenced passport and idempotency key to exactly one
// request. It does not log upstream bodies or return arbitrary upstream errors.
func (b *Bridge) Invoke(ctx context.Context, s api.RemoteToolSpec, args json.RawMessage, passport, idempotencyKey string) (json.RawMessage, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := api.ValidateRemoteToolSpec(s); err != nil {
		return nil, err
	}
	raw, err := Endpoint(s)
	if err != nil {
		return nil, err
	}
	e, ok := b.endpoints[raw]
	if !ok {
		return nil, api.ErrForbidden
	}
	if _, err = hex.DecodeString(idempotencyKey); len(idempotencyKey) != 64 || err != nil || passport == "" || len(passport) > 32<<10 || !safeHeaderValue(passport) {
		return nil, api.ErrForbidden
	}
	trimmed := bytes.TrimSpace(args)
	if len(args) > maxWireBytes || len(trimmed) == 0 || trimmed[0] != '{' || !json.Valid(trimmed) {
		return nil, api.ErrInvalid
	}
	ms := s.TimeoutMS
	if ms == 0 {
		ms = 10000
	}
	select {
	case e.active <- struct{}{}:
		defer func() { <-e.active }()
	default:
		return nil, ErrBusy
	}
	select {
	case b.active <- struct{}{}:
		defer func() { <-b.active }()
	default:
		return nil, ErrBusy
	}
	if err := defcon.CheckExternalTool(s.SideEffectClass); err != nil {
		return nil, err
	}
	ticket, err := e.breaker.admit(time.Now())
	if err != nil {
		return nil, err
	}
	requestCtx, cancel := context.WithTimeout(ctx, time.Duration(ms)*time.Millisecond)
	defer cancel()
	var result json.RawMessage
	var sample health
	if s.Type == "HTTP_WEBHOOK" {
		b.mu.Lock()
		closed := b.closed
		b.mu.Unlock()
		if closed {
			err = errClosed
		} else {
			result, sample, err = b.httpCall(requestCtx, s, raw, args, passport, idempotencyKey)
		}
	} else {
		result, sample, err = b.grpcCall(requestCtx, s, raw, e, args, passport, idempotencyKey)
	}
	if ctx.Err() != nil {
		e.breaker.finish(ticket, time.Now(), b.config, ignored)
		return nil, ctx.Err()
	}
	if errors.Is(requestCtx.Err(), context.DeadlineExceeded) && err != nil {
		sample = failed
		err = fault.New(fault.TransientUpstream, err)
	}
	e.breaker.finish(ticket, time.Now(), b.config, sample)
	return result, err
}

func (b *Bridge) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil
	}
	b.closed = true
	b.client.CloseIdleConnections()
	var err error
	for _, e := range b.endpoints {
		if e.conn != nil {
			err = errors.Join(err, e.conn.Close())
		}
	}
	return err
}

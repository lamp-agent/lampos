package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/computer/edge/routing"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

const edgeRPCPath = "/internal/edge/v1/read"

// The largest request carries a 2 MiB base64-encoded file and a signed passport.
const edgePeerRequestLimit = 3 << 20
const edgePeerResponseLimit = 1 << 20

type EdgeConfig struct {
	Enabled        bool              `yaml:"enabled"`
	GatewayID      string            `yaml:"gateway_id"`
	AdvertiseURL   string            `yaml:"advertise_url"`
	DiscoveryTTL   time.Duration     `yaml:"discovery_ttl"`
	Gateways       map[string]string `yaml:"gateways"`
	ReconnectGrace time.Duration     `yaml:"reconnect_grace"`
	proofClock     func() time.Time
}

func (c EdgeConfig) proofTime() time.Time {
	if c.proofClock != nil {
		return c.proofClock()
	}
	return time.Now()
}

func (c EdgeConfig) discoveryTTL() time.Duration {
	if c.DiscoveryTTL == 0 {
		return routing.DefaultDiscoveryTTL
	}
	return c.DiscoveryTTL
}

func (c EdgeConfig) validate() error {
	if c.ReconnectGrace < 0 || c.ReconnectGrace > time.Minute || len(c.Gateways) > 256 || c.GatewayID != "" && !edge.ValidBindingID(c.GatewayID) {
		return fmt.Errorf("%w: invalid edge routing configuration", api.ErrInvalid)
	}
	if c.DiscoveryTTL != 0 && c.DiscoveryTTL < time.Millisecond {
		return fmt.Errorf("%w: edge discovery_ttl must be at least 1ms", api.ErrInvalid)
	}
	if c.AdvertiseURL != "" {
		if err := routing.ValidateGatewayURL(c.AdvertiseURL); err != nil {
			return err
		}
	}
	for id, raw := range c.Gateways {
		if !edge.ValidBindingID(id) {
			return fmt.Errorf("%w: invalid internal edge gateway", api.ErrInvalid)
		}
		if err := routing.ValidateGatewayURL(raw); err != nil {
			return err
		}
	}
	return nil
}

// Connect directly to a verified private IP for each peer. TLS checks its
// hostname, and redirects and ambient HTTP proxies cannot carry credentials away.
func newEdgeHTTP() *http.Client {
	dialer := &net.Dialer{Timeout: 3 * time.Second, KeepAlive: 30 * time.Second}
	t := &http.Transport{MaxIdleConns: 64, MaxIdleConnsPerHost: 16, MaxConnsPerHost: 128, IdleConnTimeout: time.Minute, TLSHandshakeTimeout: 3 * time.Second}
	t.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(address)
		if err != nil {
			return nil, api.ErrInvalid
		}
		addresses, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
		if err != nil {
			return nil, err
		}
		for _, ip := range addresses {
			ip = ip.Unmap()
			if ip.IsLoopback() || ip.IsPrivate() && !strings.EqualFold(host, "localhost") {
				c, e := dialer.DialContext(ctx, network, net.JoinHostPort(ip.String(), port))
				if e == nil {
					return c, nil
				}
				err = e
			}
		}
		if err != nil {
			return nil, err
		}
		return nil, api.ErrForbidden
	}
	return &http.Client{Transport: t, Timeout: 6 * time.Minute, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}

func (s *service) initEdgeRouting(ctx context.Context) error {
	cfg := s.config.Edge
	if !cfg.Enabled || (!s.roles.Gateway && !s.roles.Harness) {
		return nil
	}
	if err := cfg.validate(); err != nil {
		return err
	}
	if s.edgeRegistry == nil {
		return errors.New("edge registry unavailable")
	}
	var auth *identity.Authority
	if s.roles.Gateway {
		auth = s.access.userAuthority
	} else {
		auth = s.runtimeAuthority
	}
	var err error
	s.edgeVerifier, err = auth.EdgeVerifier()
	if err != nil {
		return err
	}
	var dir routing.Directory
	if s.cache == nil && s.config.Storage.Driver != "memory" && s.useSharedCache(os.Getenv) {
		if err = s.connectCache(os.Getenv); err != nil {
			return err
		}
	}
	if s.cache != nil {
		s.edgePeers = routing.NewValkeyDirectory(s.cache)
		dir = s.edgePeers
	} else {
		dir = routing.NewMemoryDirectory()
	}
	id := ""
	if s.roles.Gateway {
		id = cfg.GatewayID
		if id == "" && s.roles.Harness && len(cfg.Gateways) == 0 && cfg.AdvertiseURL == "" {
			id = "local"
		}
		if !edge.ValidBindingID(id) {
			return errors.New("edge gateway requires its own valid gateway_id")
		}
		if cfg.AdvertiseURL != "" {
			if s.edgePeers == nil {
				return errors.New("edge advertise_url requires shared Valkey")
			}
		} else if cfg.Gateways[id] == "" && (!s.roles.Harness || len(cfg.Gateways) > 0) {
			return errors.New("edge gateway requires advertise_url or a configured internal address for its gateway_id")
		}
	}
	if !s.roles.Gateway && len(cfg.Gateways) == 0 && s.edgePeers == nil {
		return errors.New("edge runtime requires internal gateway addresses or shared Valkey discovery")
	}
	grace := cfg.ReconnectGrace
	if grace == 0 {
		grace = 10 * time.Second
	}
	s.edgePeerHTTP = newEdgeHTTP()
	s.edgeRouter, err = routing.New(id, dir, grace, s.checkEdgeGeneration, s.authorizeEdgeRoute, s.forwardEdge)
	if err == nil && s.roles.Gateway && cfg.AdvertiseURL != "" {
		// The service context is cancelled when graceful drain begins. close
		// also stops and joins the registration before closing the cache.
		s.stopEdgeAdvertisement, err = s.edgePeers.AdvertiseGateway(ctx, id, cfg.AdvertiseURL, cfg.discoveryTTL())
	}
	return err
}

func (s *service) attachEdge(ctx context.Context, owner api.Scope, device, mount, generation string, ch routing.Channel) (*routing.Lease, error) {
	if s.edgeRouter == nil {
		return nil, api.ErrForbidden
	}
	if err := defcon.CheckWrite(); err != nil {
		return nil, err
	}
	return s.edgeRouter.Attach(ctx, owner, device, mount, generation, ch)
}
func (s *service) dispatchEdge(ctx context.Context, owner api.Scope, q edge.Request) (edge.Response, error) {
	if s.edgeRouter == nil {
		return edge.Response{}, api.ErrForbidden
	}
	// Fail immediately on an invalid grant even when a device is offline.
	if _, err := s.edgeVerifier.VerifyEdgePassport(q); err != nil || owner != q.Owner {
		return edge.Response{}, api.ErrForbidden
	}
	return s.edgeRouter.Dispatch(ctx, owner, q)
}
func (s *service) checkEdgeGeneration(ctx context.Context, owner api.Scope, device string, at routing.Route) error {
	current, err := s.edgeRegistry.DeviceIdentity(ctx, device)
	if err != nil {
		return err
	}
	if current.Owner != owner {
		return api.ErrForbidden
	}
	if current.GatewayID != at.Gateway || current.ConnectionID != at.Generation {
		return routing.ErrDisconnected
	}
	return nil
}
func (s *service) authorizeEdgeRoute(ctx context.Context, at routing.Route, q edge.Request) error {
	c, err := s.edgeVerifier.VerifyEdgePassport(q)
	if err != nil {
		return api.ErrForbidden
	}
	bound, err := s.edgeRegistry.Binding(ctx, q.Owner, q.SessionID)
	if err != nil {
		return err
	}
	if bound.DeviceID != q.DeviceID || bound.MountID != q.MountID {
		return api.ErrForbidden
	}
	current, err := s.edgeRegistry.DeviceIdentity(ctx, q.DeviceID)
	if err != nil {
		return err
	}
	if current.Owner != q.Owner {
		return api.ErrForbidden
	}
	if current.GatewayID != at.Gateway || current.ConnectionID != at.Generation {
		return routing.ErrDisconnected
	}
	if current.MountID != q.MountID || !current.Capabilities.Allows(q.Operation, q.Port) {
		return api.ErrForbidden
	}
	if s.roles.Harness {
		return s.checkEdgeRun(ctx, q, *c.Act)
	}
	if s.brain == nil {
		return api.ErrForbidden
	}
	response, err := s.brain.post(ctx, "VerifyEdgeRead", q)
	if err != nil {
		return api.ErrForbidden
	}
	return response.Close()
}

func (s *service) checkEdgeExecutionApproval(ctx context.Context, q edge.Request) error {
	if s.runs == nil {
		return api.ErrForbidden
	}
	run, err := s.runs.GetRun(ctx, q.Owner, q.RunID)
	if err != nil {
		return err
	}
	return engine.VerifyEdgeExecutionApproval(run, q)
}

func (s *service) checkEdgeRun(ctx context.Context, q edge.Request, a identity.Actor) error {
	if err := s.checkLease(ctx, q.Owner, a); err != nil {
		return err
	}
	if q.Operation == edge.Exec {
		return s.checkEdgeExecutionApproval(ctx, q)
	}
	return nil
}

func (s *service) verifyEdgeRead(w http.ResponseWriter, r *http.Request) {
	var q edge.Request
	if !s.roles.Harness || s.edgeVerifier == nil || decodeEdgePeerMessage(r.Body, &q, edgePeerRequestLimit) != nil {
		fail(w, api.ErrForbidden)
		return
	}
	c, err := s.edgeVerifier.VerifyEdgePassport(q)
	if err != nil || s.checkEdgeRun(r.Context(), q, *c.Act) != nil {
		fail(w, api.ErrForbidden)
		return
	}
	writeJSON(w, http.StatusOK, struct{}{})
}

func decodeEdgePeerMessage(r io.Reader, v any, limit int64) error {
	b, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return err
	}
	if int64(len(b)) > limit {
		return api.ErrInvalid
	}
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if d.Decode(v) != nil || d.Decode(&struct{}{}) != io.EOF {
		return api.ErrInvalid
	}
	return nil
}

type edgeEnvelope struct {
	Route   routing.Route `json:"route"`
	Request edge.Request  `json:"request"`
}

func (s *service) mountEdgeRPC(m *http.ServeMux) {
	if s.roles.Gateway && s.edgeRouter != nil {
		m.HandleFunc("POST "+edgeRPCPath, s.receiveEdge)
		m.HandleFunc("GET "+edgePreviewRPCPath, s.receiveEdgePreview)
	}
}
func (s *service) receiveEdge(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	raw, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || s.access == nil || s.access.userAuthority == nil {
		w.WriteHeader(401)
		return
	}
	if _, err := s.access.userAuthority.VerifyWorkload(raw, identity.Runtime); err != nil {
		w.WriteHeader(401)
		return
	}
	var in edgeEnvelope
	if err := decodeEdgePeerMessage(r.Body, &in, edgePeerRequestLimit); err != nil {
		w.WriteHeader(400)
		return
	}
	v, err := s.edgeRouter.Local(r.Context(), in.Route, in.Request)
	if err != nil {
		switch {
		case errors.Is(err, routing.ErrDisconnected):
			w.WriteHeader(503)
		case errors.Is(err, fs.ErrNotExist):
			w.WriteHeader(404)
		case errors.Is(err, api.ErrInvalid):
			w.WriteHeader(400)
		case errors.Is(err, api.ErrConflict):
			w.WriteHeader(429)
		case errors.Is(err, context.DeadlineExceeded):
			w.WriteHeader(504)
		default:
			w.WriteHeader(403)
		}
		return
	}
	writeJSON(w, 200, v)
}
func (s *service) forwardEdge(ctx context.Context, at routing.Route, q edge.Request) (edge.Response, error) {
	var z edge.Response
	timeout := 25 * time.Second
	if q.Operation == edge.Exec {
		seconds := q.TimeoutSeconds
		if seconds == 0 {
			seconds = 30
		}
		timeout = time.Duration(seconds)*time.Second + 10*time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if s.runtimeAuthority == nil || s.edgePeerHTTP == nil {
		return z, api.ErrForbidden
	}
	origin, err := s.edgeGatewayURL(ctx, at.Gateway)
	if err != nil {
		return z, err
	}
	data, err := json.Marshal(edgeEnvelope{at, q})
	if err != nil {
		return z, err
	}
	raw, err := s.runtimeAuthority.MintWorkload(identity.Gateway)
	if err != nil {
		return z, err
	}
	in, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(origin, "/")+edgeRPCPath, bytes.NewReader(data))
	if err != nil {
		return z, api.ErrInvalid
	}
	in.Header.Set("Authorization", "Bearer "+raw)
	in.Header.Set("Content-Type", "application/json")
	telemetry.Inject(ctx, in.Header)
	out, err := s.edgePeerHTTP.Do(in)
	if err != nil {
		if ctx.Err() != nil {
			return z, ctx.Err()
		}
		return z, routing.ErrDisconnected
	}
	defer out.Body.Close()
	switch out.StatusCode {
	case 200:
		if err = decodeEdgePeerMessage(out.Body, &z, edgePeerResponseLimit); err != nil {
			return edge.Response{}, err
		}
		if err = z.Validate(q.Operation); err != nil {
			return edge.Response{}, err
		}
		return z, nil
	case 400:
		return z, api.ErrInvalid
	case 404:
		return z, fs.ErrNotExist
	case 429:
		return z, api.ErrConflict
	case 503:
		return z, routing.ErrDisconnected
	case 504:
		return z, context.DeadlineExceeded
	default:
		return z, api.ErrForbidden
	}
}

func (s *service) edgeGatewayURL(ctx context.Context, id string) (string, error) {
	if origin, ok := s.config.Edge.Gateways[id]; ok {
		return origin, routing.ValidateGatewayURL(origin)
	}
	if s.edgePeers == nil {
		return "", api.ErrForbidden
	}
	return s.edgePeers.GatewayURL(ctx, id)
}

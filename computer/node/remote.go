package node

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/coder/websocket"
	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/computer/drivers"
	"github.com/lamp-agent/lampos/computer/guestd"
	"github.com/lamp-agent/lampos/computer/lifecycle"
	"github.com/lamp-agent/lampos/computer/scheduler"
	"github.com/lamp-agent/lampos/computer/security"
	"github.com/lamp-agent/lampos/computer/snapshot"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

type endpoint struct {
	base   string
	client *http.Client
}
type Remote struct {
	endpoints      map[string]endpoint
	bearer         string
	workerSecurity security.SandboxSecuritySpec
}

func validSegment(s string) bool {
	return len(s) > 0 && len(s) <= 128 && s != "." && s != ".." && utf8.ValidString(s) &&
		strings.TrimSpace(s) == s && !strings.ContainsAny(s, "/\\") && strings.IndexFunc(s, unicode.IsControl) == -1
}

// NewRemote pins the cluster node role in addition to normal HTTPS hostname
// and CA verification. A bearer switches all origins to literal loopback HTTP.
func NewRemote(origins map[string]string, client *http.Client, bearer string, policy ...security.SandboxSecuritySpec) (*Remote, error) {
	if len(origins) == 0 || strings.ContainsAny(bearer, "\r\n") || len(policy) > 1 {
		return nil, api.ErrInvalid
	}
	if client == nil {
		client = &http.Client{}
	}
	base := client.Transport
	if base == nil {
		base = http.DefaultTransport
	}
	baseTransport, ok := base.(*http.Transport)
	if !ok {
		return nil, errors.New("node RPC requires a configurable HTTP transport")
	}
	worker := security.Default()
	if len(policy) == 1 {
		var err error
		worker, err = policy[0].Normalize()
		if err != nil {
			return nil, err
		}
	}
	remote := &Remote{endpoints: map[string]endpoint{}, bearer: bearer, workerSecurity: worker}
	for id, addr := range origins {
		u, err := url.Parse(addr)
		if err != nil || !validSegment(id) || u.Host == "" || u.User != nil || u.Opaque != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
			return nil, api.ErrInvalid
		}
		tr := baseTransport.Clone()
		tr.Proxy = nil
		tr.DialTLS = nil
		tr.DialTLSContext = nil
		// Use HTTP/1.1 for the private WebSocket handshake. The multiplexed
		// guest connection transported inside it speaks HTTP/2.
		p := new(http.Protocols)
		p.SetHTTP1(true)
		tr.Protocols = p
		if bearer != "" {
			if u.Scheme != "http" || !net.ParseIP(u.Hostname()).IsLoopback() {
				return nil, errors.New("development node origin must be numeric loopback HTTP")
			}
		} else {
			if u.Scheme != "https" || tr.TLSClientConfig == nil || tr.TLSClientConfig.InsecureSkipVerify || len(tr.TLSClientConfig.Certificates) == 0 && tr.TLSClientConfig.GetClientCertificate == nil {
				return nil, errors.New("node control requires verified mutual TLS")
			}
			cfg := tr.TLSClientConfig.Clone()
			cfg.ServerName = u.Hostname()
			cfg.NextProtos = []string{"http/1.1"}
			cfg.MinVersion = max(cfg.MinVersion, tls.VersionTLS12)
			previous := cfg.VerifyConnection
			cfg.VerifyConnection = func(cs tls.ConnectionState) error {
				if previous != nil {
					if err := previous(cs); err != nil {
						return err
					}
				}
				if !VerifiedPeerURI(&cs, "lamp://cluster/node/"+url.PathEscape(id)) {
					return api.ErrForbidden
				}
				return nil
			}
			tr.TLSClientConfig = cfg
		}
		c := *client
		c.Transport = tr
		c.Jar = nil
		c.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
		remote.endpoints[id] = endpoint{u.Scheme + "://" + u.Host, &c}
	}
	return remote, nil
}
func (r *Remote) Close() {
	for _, ep := range r.endpoints {
		ep.client.CloseIdleConnections()
	}
}
func (r *Remote) headers() http.Header {
	h := make(http.Header)
	if r.bearer != "" {
		h.Set("Authorization", "Bearer "+r.bearer)
	}
	return h
}
func remoteError(code int) error {
	var cause error
	switch code {
	case 400:
		cause = api.ErrInvalid
	case 401, 403:
		cause = api.ErrForbidden
	case 404:
		cause = lifecycle.ErrNotFound
	case 409:
		cause = api.ErrConflict
	case 429:
		cause = scheduler.ErrCapacity
	case 504:
		cause = context.DeadlineExceeded
	default:
		cause = fault.UpstreamHTTP(code, 0, errors.New("node RPC unavailable"))
	}
	return fmt.Errorf("node HTTP %d: %w", code, cause)
}
func (r *Remote) call(ctx context.Context, id, action string, q request, out any) error {
	ep, ok := r.endpoints[id]
	if !ok {
		return fmt.Errorf("%w: unknown node", api.ErrInvalid)
	}
	b, err := json.Marshal(q)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, "POST", ep.base+nodePrefix+action, bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header = r.headers()
	req.Header.Set("Content-Type", "application/json")
	telemetry.Inject(ctx, req.Header)
	res, err := ep.client.Do(req)
	if err != nil {
		return fault.Transport(err)
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return remoteError(res.StatusCode)
	}
	b, err = io.ReadAll(io.LimitReader(res.Body, (64<<10)+1))
	if err != nil {
		return err
	}
	if len(b) > 64<<10 || !json.Valid(b) {
		return api.ErrInvalid
	}
	if out == nil {
		return nil
	}
	return json.Unmarshal(b, out)
}
func (r *Remote) Boot(ctx context.Context, s drivers.Spec, ref *snapshot.Ref) error {
	return r.call(ctx, s.NodeID, "boot", request{Spec: &s, Restore: ref}, nil)
}
func (r *Remote) Pause(ctx context.Context, s drivers.Spec) error {
	return r.call(ctx, s.NodeID, "pause", request{Spec: &s}, nil)
}
func (r *Remote) Resume(ctx context.Context, s drivers.Spec) error {
	return r.call(ctx, s.NodeID, "resume", request{Spec: &s}, nil)
}
func (r *Remote) Destroy(ctx context.Context, s drivers.Spec) error {
	return r.call(ctx, s.NodeID, "destroy", request{Spec: &s}, nil)
}
func (r *Remote) Activity(ctx context.Context, s drivers.Spec) (drivers.Activity, error) {
	var v drivers.Activity
	err := r.call(ctx, s.NodeID, "activity", request{Spec: &s}, &v)
	return v, err
}
func (r *Remote) Backup(ctx context.Context, s drivers.Spec) (snapshot.Ref, error) {
	var v snapshot.Ref
	err := r.call(ctx, s.NodeID, "backup", request{Spec: &s}, &v)
	return v, err
}
func (r *Remote) PrepareWorker(ctx context.Context, id, worker string) error {
	return r.call(ctx, id, "prepare-worker", request{NodeID: id, Worker: worker, WorkerSecurity: &r.workerSecurity}, nil)
}
func (r *Remote) DestroyWorker(ctx context.Context, id, worker string) error {
	return r.call(ctx, id, "destroy-worker", request{NodeID: id, Worker: worker}, nil)
}
func (r *Remote) Guest(ctx context.Context, s drivers.Spec) (*guestd.Client, error) {
	var v guestAccess
	if err := r.call(ctx, s.NodeID, "guest", request{Spec: &s}, &v); err != nil {
		return nil, err
	}
	if v.Spec != s {
		return nil, api.ErrForbidden
	}
	return r.guestClient(s, v.Token)
}
func (r *Remote) WorkerGuest(ctx context.Context, w scheduler.Worker) (*guestd.Client, error) {
	var v guestAccess
	if err := r.call(ctx, w.NodeID, "worker-guest", request{NodeID: w.NodeID, Worker: w.ID, WorkerSecurity: &r.workerSecurity}, &v); err != nil {
		return nil, err
	}
	if v.Spec.NodeID != w.NodeID || v.Spec.Owner != (api.Scope{TenantID: "lamp-internal-pool", UserID: w.NodeID}) || v.Spec.SandboxID != "worker-"+w.ID || v.Spec.Validate() != nil {
		return nil, api.ErrForbidden
	}
	if v.Spec.Security != r.workerSecurity {
		return nil, api.ErrForbidden
	}
	return r.guestClient(v.Spec, v.Token)
}
func (r *Remote) guestClient(s drivers.Spec, token string) (*guestd.Client, error) {
	return guestd.NewClient(s.InstanceID(), token, func(ctx context.Context) (net.Conn, error) {
		b, err := json.Marshal(s)
		if err != nil {
			return nil, err
		}
		ep := r.endpoints[s.NodeID]
		h := r.headers()
		h.Set(specHeader, base64.RawURLEncoding.EncodeToString(b))
		telemetry.Inject(ctx, h)
		dst := "ws" + strings.TrimPrefix(ep.base, "http") + nodePrefix + "guest/tunnel"
		ws, res, err := websocket.Dial(ctx, dst, &websocket.DialOptions{HTTPClient: ep.client, HTTPHeader: h, CompressionMode: websocket.CompressionDisabled})
		if err != nil {
			if res != nil {
				return nil, remoteError(res.StatusCode)
			}
			return nil, err
		}
		// HTTP/2 owns the returned transport after DialContext returns.
		// Its Close/idle timeout terminates the underlying connection.
		return websocket.NetConn(context.Background(), ws, websocket.MessageBinary), nil
	})
}

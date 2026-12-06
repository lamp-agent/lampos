package cluster

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/computer/hands"
	"github.com/lamp-agent/lampos/computer/node"
	"github.com/lamp-agent/lampos/computer/scheduler"
	"github.com/lamp-agent/lampos/computer/security"
	"github.com/lamp-agent/lampos/pkg/lifecycle"
	"github.com/lamp-agent/lampos/pkg/plugin"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

type TLSFiles struct {
	CertFile string `json:"cert_file"`
	KeyFile  string `json:"key_file"`
	CAFile   string `json:"ca_file"`
}

func (f TLSFiles) config() (*tls.Config, error) {
	if f.CertFile == "" || f.KeyFile == "" || f.CAFile == "" {
		return nil, errors.New("incomplete cluster TLS configuration")
	}
	cert, err := tls.LoadX509KeyPair(f.CertFile, f.KeyFile)
	if err != nil {
		return nil, err
	}
	ca, err := os.ReadFile(f.CAFile)
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		return nil, errors.New("invalid cluster certificate authority")
	}
	return &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{cert}, RootCAs: roots, ClientCAs: roots}, nil
}

func numericLoopback(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	return err == nil && net.ParseIP(host).IsLoopback()
}

func serveHTTP(ctx context.Context, c ServeConfig, h http.Handler, onReady ...func()) error {
	if h == nil {
		return api.ErrInvalid
	}
	server := &http.Server{Addr: c.Listen, Handler: telemetry.WithLocalMetrics(h), ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 90 * time.Second, MaxHeaderBytes: 32 << 10}
	if c.Role == "control" {
		server.MaxHeaderBytes = hands.MaxRequestHeaderBytes
	}
	if c.DevBearer {
		if c.TLS != (TLSFiles{}) || !numericLoopback(c.Listen) {
			return api.ErrInvalid
		}
	} else {
		config, err := c.TLS.config()
		if err != nil {
			return err
		}
		config.ClientAuth = tls.RequireAndVerifyClientCert
		if c.Role == "control" {
			// The public Hands handler authenticates its existing workload
			// JWT. The heartbeat route independently requires the node cert.
			config.ClientAuth = tls.VerifyClientCertIfGiven
		}
		server.TLSConfig = config
	}
	ln, err := net.Listen("tcp", c.Listen)
	if err != nil {
		return err
	}
	defer ln.Close()
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, ready := range onReady {
		if ready != nil {
			ready()
		}
	}
	return lifecycle.Serve(ctx, server, ln, lifecycle.Options{TLS: !c.DevBearer, DefaultProbes: true})
}

// A node's outbound heartbeat transport verifies the server hostname, issuing
// CA and controller URI before the HTTP request can reach the peer.
type heartbeatTLS struct{ *http.Transport }

func clusterHTTPClient(c ServeConfig) (*http.Client, error) {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.Proxy = nil
	tr.ResponseHeaderTimeout = 30 * time.Second
	tr.IdleConnTimeout = 90 * time.Second
	client := &http.Client{Transport: tr, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	if c.DevBearer {
		if c.TLS != (TLSFiles{}) {
			return nil, api.ErrInvalid
		}
		return client, nil
	}
	config, err := c.TLS.config()
	if err != nil {
		return nil, err
	}
	switch c.Role {
	case "node":
		config.VerifyConnection = func(cs tls.ConnectionState) error {
			if !node.VerifiedPeerURI(&cs, "lamp://cluster/controller") {
				return api.ErrForbidden
			}
			return nil
		}
		client.Transport = heartbeatTLS{tr}
	case "control":
		// NewRemote adds a different node URI for each configured endpoint.
	default:
		return nil, api.ErrInvalid
	}
	tr.TLSClientConfig = config
	return client, nil
}

const heartbeatPath = "/v1/cluster/heartbeat"

type heartbeatPayload struct {
	DataRegion     string                       `json:"data_region"`
	Plugins        []plugin.Descriptor          `json:"plugins,omitempty"`
	Driver         string                       `json:"driver"`
	ID             string                       `json:"id"`
	CPU            int64                        `json:"cpu_millis"`
	Memory         int64                        `json:"memory_bytes"`
	Disk           int64                        `json:"disk_bytes"`
	OtherCPU       int64                        `json:"other_cpu_millis"`
	OtherMemory    int64                        `json:"other_memory_bytes"`
	OtherDisk      int64                        `json:"other_disk_bytes"`
	Active         int                          `json:"active_sandboxes"`
	DiskPressure   bool                         `json:"disk_pressure,omitempty"`
	MemoryPressure bool                         `json:"memory_pressure,omitempty"`
	WorkerSecurity security.SandboxSecuritySpec `json:"worker_security"`
}

func withHeartbeat(h http.Handler, control *ControlConfig, bearer string, db scheduler.Coordinator, observe func(heartbeatPayload)) http.Handler {
	expected := sha256.Sum256([]byte(bearer))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != heartbeatPath {
			h.ServeHTTP(w, r)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", "POST")
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if r.URL.RawQuery != "" || r.Header.Get("Origin") != "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if bearer != "" {
			v, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
			got := sha256.Sum256([]byte(v))
			if r.TLS != nil || !numericLoopback(r.RemoteAddr) || !ok || subtle.ConstantTimeCompare(got[:], expected[:]) != 1 {
				w.WriteHeader(http.StatusForbidden)
				return
			}
		} else if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 128<<10))
		d.DisallowUnknownFields()
		var payload heartbeatPayload
		if d.Decode(&payload) != nil || d.Decode(&struct{}{}) != io.EOF || len(payload.Plugins) > 2 {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if _, ok := control.Nodes[payload.ID]; !ok || bearer == "" && !node.VerifiedPeerURI(r.TLS, "lamp://cluster/node/"+payload.ID) {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		want, err := control.WorkerSecurity.Normalize()
		if err != nil || payload.WorkerSecurity.Validate() != nil || payload.WorkerSecurity != want {
			w.WriteHeader(http.StatusConflict)
			return
		}
		n := scheduler.Node{ID: payload.ID, DataRegion: payload.DataRegion, Capacity: scheduler.Resources{CPUMillis: payload.CPU, MemoryBytes: payload.Memory, DiskBytes: payload.Disk}, OtherUsed: scheduler.Resources{CPUMillis: payload.OtherCPU, MemoryBytes: payload.OtherMemory, DiskBytes: payload.OtherDisk}, ActiveSandboxes: payload.Active, MemoryPressure: payload.MemoryPressure}
		if err := db.Heartbeat(r.Context(), n); err != nil {
			if errors.Is(err, api.ErrInvalid) {
				w.WriteHeader(http.StatusBadRequest)
			} else {
				w.WriteHeader(http.StatusServiceUnavailable)
			}
			return
		}
		if observe != nil {
			observe(payload)
		}
		w.WriteHeader(http.StatusNoContent)
	})
}

func sendHeartbeat(ctx context.Context, client *http.Client, origin, bearer string, n scheduler.Node, diskPressure bool, workerSecurity security.SandboxSecuritySpec, driver string, plugins ...plugin.Descriptor) error {
	u, err := url.Parse(origin)
	if err != nil || u.Hostname() == "" || u.User != nil || u.Opaque != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.Path != "" && u.Path != "/" || client == nil {
		return api.ErrInvalid
	}
	if bearer != "" {
		if u.Scheme != "http" || !net.ParseIP(u.Hostname()).IsLoopback() || strings.ContainsAny(bearer, "\r\n") {
			return api.ErrInvalid
		}
	} else {
		if _, ok := client.Transport.(heartbeatTLS); !ok || u.Scheme != "https" {
			return api.ErrForbidden
		}
	}
	payload := heartbeatPayload{ID: n.ID, DataRegion: n.DataRegion, Driver: driver, Plugins: plugins, CPU: n.Capacity.CPUMillis, Memory: n.Capacity.MemoryBytes, Disk: n.Capacity.DiskBytes, OtherCPU: n.OtherUsed.CPUMillis, OtherMemory: n.OtherUsed.MemoryBytes, OtherDisk: n.OtherUsed.DiskBytes, Active: n.ActiveSandboxes, DiskPressure: diskPressure, MemoryPressure: n.MemoryPressure, WorkerSecurity: workerSecurity}
	data, err := json.Marshal(payload)
	if err != nil || len(data) > 128<<10 {
		// Optional diagnostics cannot suppress a placement heartbeat.
		payload.Plugins = nil
		data, err = json.Marshal(payload)
	}
	if err != nil {
		return err
	}
	u.Path = heartbeatPath
	req, err := http.NewRequestWithContext(ctx, "POST", u.String(), bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	c := *client
	c.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	c.Jar = nil
	res, err := c.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode == http.StatusForbidden {
		return api.ErrForbidden
	}
	if res.StatusCode != http.StatusNoContent {
		return fmt.Errorf("cluster heartbeat returned HTTP %d", res.StatusCode)
	}
	return nil
}

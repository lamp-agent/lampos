// Package dockerdev controls a node-local Linux Docker Engine. Sandbox
// processes never receive a daemon handle or join the relay's network.
package dockerdev

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/computer/drivers"
	"github.com/lamp-agent/lampos/computer/security/egress"
)

type Config struct {
	Host, Image, Runtime string
	GuestKey             []byte
	AllowedOrigins       []string
}

type Driver struct {
	cfg                   Config
	http                  *http.Client
	locks                 [64]sync.Mutex
	origins, filteredHash string
}

func New(cfg Config) (*Driver, error) {
	if len(cfg.GuestKey) < 32 || strings.TrimSpace(cfg.Image) == "" || strings.ContainsAny(cfg.Image, " \t\n\r") || cfg.Runtime != "" && cfg.Runtime != "runsc" {
		return nil, fmt.Errorf("%w: invalid Docker guest image, runtime or node key", api.ErrInvalid)
	}
	host := cfg.Host
	if host == "" {
		host = os.Getenv("DOCKER_HOST")
	}
	if host == "" {
		switch runtime.GOOS {
		case "windows":
			host = "npipe:////./pipe/docker_engine"
		case "darwin":
			home, _ := os.UserHomeDir()
			for _, p := range []string{filepath.Join(home, ".docker/run/docker.sock"), filepath.Join(home, ".orbstack/run/docker.sock")} {
				if fi, err := os.Stat(p); err == nil && fi.Mode()&os.ModeSocket != 0 {
					host = "unix://" + p
					break
				}
			}
		}
		if host == "" {
			host = "unix:///var/run/docker.sock"
		}
	}
	dial, err := engineDialer(host)
	if err != nil {
		return nil, err
	}
	cfg.GuestKey = bytes.Clone(cfg.GuestKey)
	d := &Driver{cfg: cfg, http: &http.Client{Transport: &http.Transport{DialContext: dial, IdleConnTimeout: 30 * time.Second, MaxIdleConnsPerHost: 8}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
	if len(cfg.AllowedOrigins) > 0 {
		origins := slices.Clone(cfg.AllowedOrigins)
		slices.Sort(origins)
		if err := egress.ValidateOrigins(origins); err != nil {
			return nil, err
		}
		raw, err := json.Marshal(origins)
		if err != nil {
			return nil, err
		}
		d.cfg.AllowedOrigins = origins
		d.origins = string(raw)
		d.filteredHash = egress.OriginDigest(origins)
	}
	return d, nil
}

// Close releases idle Engine connections. Running sandboxes remain owned
// by the lifecycle controller and can reattach after a node process restart.
func (d *Driver) Close() error {
	d.http.CloseIdleConnections()
	return nil
}

func engineDialer(host string) (func(context.Context, string, string) (net.Conn, error), error) {
	u, err := url.Parse(host)
	if err != nil || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, api.ErrInvalid
	}
	d := net.Dialer{}
	switch u.Scheme {
	case "unix":
		if u.Host != "" || !strings.HasPrefix(u.Path, "/") {
			return nil, api.ErrInvalid
		}
		return func(ctx context.Context, _, _ string) (net.Conn, error) { return d.DialContext(ctx, "unix", u.Path) }, nil
	case "npipe":
		p := strings.TrimPrefix(u.Path, "//./pipe/")
		if u.Host != "" || p == u.Path || p == "" || strings.ContainsAny(p, "/\\") {
			return nil, api.ErrInvalid
		}
		return pipeDialer(p)
	case "tcp":
		host := u.Hostname()
		if strings.EqualFold(host, "localhost") {
			host = "127.0.0.1"
		}
		ip := net.ParseIP(host)
		if ip == nil || !ip.IsLoopback() || u.Port() == "" || u.Path != "" || os.Getenv("DOCKER_TLS_VERIFY") != "" {
			return nil, fmt.Errorf("%w: Docker TCP requires a node-local loopback endpoint without TLS", api.ErrInvalid)
		}
		return func(ctx context.Context, _, _ string) (net.Conn, error) {
			return d.DialContext(ctx, "tcp", net.JoinHostPort(host, u.Port()))
		}, nil
	default:
		return nil, fmt.Errorf("%w: unsupported node-local DOCKER_HOST", api.ErrInvalid)
	}
}

var errMissing = errors.New("Docker object missing")
var errConflict = errors.New("Docker object conflict")

func (d *Driver) request(ctx context.Context, method, path string, body io.Reader, content string) (io.ReadCloser, error) {
	req, err := http.NewRequestWithContext(ctx, method, "http://docker/v1.44"+path, body)
	if err != nil {
		return nil, err
	}
	if content != "" {
		req.Header.Set("Content-Type", content)
	}
	r, err := d.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("Docker engine %s: %w", method, err)
	}
	if r.StatusCode >= 200 && r.StatusCode < 300 || r.StatusCode == 304 {
		return r.Body, nil
	}
	defer r.Body.Close()
	switch r.StatusCode {
	case 404:
		return nil, errMissing
	case 409:
		return nil, errConflict
	default:
		return nil, fmt.Errorf("Docker engine %s returned %d", method, r.StatusCode)
	}
}

func (d *Driver) json(ctx context.Context, method, path string, in, out any) error {
	var b io.Reader
	if in != nil {
		raw, err := json.Marshal(in)
		if err != nil {
			return err
		}
		b = bytes.NewReader(raw)
	}
	r, err := d.request(ctx, method, path, b, "application/json")
	if err != nil {
		return err
	}
	defer r.Close()
	if out == nil {
		_, err = io.Copy(io.Discard, io.LimitReader(r, 1<<20))
		return err
	}
	return json.NewDecoder(io.LimitReader(r, 4<<20)).Decode(out)
}

var _ drivers.HypervisorDriver = (*Driver)(nil)

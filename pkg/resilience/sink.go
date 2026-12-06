package resilience

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
)

// ReadMode controls reads only. All mutation classes always use a cassette.
type ReadMode string

const (
	Hermetic            ReadMode = "HERMETIC"
	PassthroughReadonly ReadMode = "PASSTHROUGH_READONLY"
)

type DrillTool struct {
	Description string
	Parameters  json.RawMessage
	Effect      api.SideEffectClass
	Result      json.RawMessage
	// ReadTwin is an operator-registered drill-only endpoint. It is never derived
	// from an Agent manifest, tool arguments, credentials or the live adapter.
	ReadTwin           string
	ReadTwinSPKISHA256 string
	peerPin            [sha256.Size]byte
}
type ShadowConfig struct {
	ReadMode ReadMode
	Tools    map[string]DrillTool
}
type ShadowToolSink struct {
	tools map[string]DrillTool
	mode  ReadMode
}

const maxTwinResult = 64 << 10

var drillToolName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_-]{0,127}$`)

func NewShadowToolSink(cfg ShadowConfig) (*ShadowToolSink, error) {
	if cfg.ReadMode == "" {
		cfg.ReadMode = Hermetic
	}
	if cfg.ReadMode != Hermetic && cfg.ReadMode != PassthroughReadonly || len(cfg.Tools) > 256 {
		return nil, api.ErrInvalid
	}
	s := &ShadowToolSink{mode: cfg.ReadMode, tools: make(map[string]DrillTool, len(cfg.Tools))}
	for name, t := range cfg.Tools {
		var schema map[string]json.RawMessage
		if !drillToolName.MatchString(name) || len(t.Description) > 4096 || len(t.Parameters) > 1<<20 || json.Unmarshal(t.Parameters, &schema) != nil || schema == nil || len(t.Result) > maxTwinResult || len(t.Result) > 0 && !json.Valid(t.Result) || !t.Effect.Valid() {
			return nil, api.ErrInvalid
		}
		if t.ReadTwin != "" || t.ReadTwinSPKISHA256 != "" {
			u, err := url.Parse(t.ReadTwin)
			if err != nil || u.Scheme != "https" || u.Opaque != "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || cfg.ReadMode != PassthroughReadonly || t.Effect != api.ReadOnly {
				return nil, api.ErrForbidden
			}
			pin, err := hex.DecodeString(t.ReadTwinSPKISHA256)
			if err != nil || len(pin) != sha256.Size || hex.EncodeToString(pin) != t.ReadTwinSPKISHA256 {
				return nil, api.ErrForbidden
			}
			copy(t.peerPin[:], pin)
			port, err := strconv.ParseUint(u.Port(), 10, 16)
			if err != nil || port == 0 {
				return nil, api.ErrForbidden
			}
			ip, err := netip.ParseAddr(u.Hostname())
			if err != nil || !ip.IsLoopback() || ip.Zone() != "" {
				return nil, api.ErrForbidden
			}
		}
		t.Parameters = slices.Clone(t.Parameters)
		t.Result = slices.Clone(t.Result)
		s.tools[name] = t
	}
	return s, nil
}

func twinTLS(host string, pin [sha256.Size]byte) *tls.Config {
	return &tls.Config{
		MinVersion: tls.VersionTLS13,
		// A dedicated pinned leaf replaces public CA trust. VerifyConnection
		// runs during the handshake, before request headers or bytes are sent.
		InsecureSkipVerify: true,
		VerifyConnection: func(state tls.ConnectionState) error {
			if len(state.PeerCertificates) == 0 {
				return api.ErrForbidden
			}
			leaf := state.PeerCertificates[0]
			digest := sha256.Sum256(leaf.RawSubjectPublicKeyInfo)
			if subtle.ConstantTimeCompare(digest[:], pin[:]) != 1 {
				return api.ErrForbidden
			}
			roots := x509.NewCertPool()
			roots.AddCert(leaf)
			_, err := leaf.Verify(x509.VerifyOptions{Roots: roots, DNSName: host})
			return err
		},
	}
}
func (s *ShadowToolSink) Names() []string {
	if s == nil {
		return nil
	}
	names := make([]string, 0, len(s.tools))
	for n := range s.tools {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}
func (s *ShadowToolSink) Definition(name string) (DrillTool, bool) {
	if s == nil {
		return DrillTool{}, false
	}
	t, ok := s.tools[name]
	t.Parameters = slices.Clone(t.Parameters)
	t.Result = slices.Clone(t.Result)
	return t, ok
}

func (s *ShadowToolSink) UsesReadTwin(name string, class api.SideEffectClass) bool {
	if s == nil || s.mode != PassthroughReadonly || class != api.ReadOnly {
		return false
	}
	t := s.tools[name]
	return t.Effect == api.ReadOnly && t.ReadTwin != ""
}

// Result performs no live adapter lookup. The sole permitted socket is an
// explicitly configured literal loopback twin for a twice-classified read.
func (s *ShadowToolSink) Result(ctx context.Context, c traffic.Compartment, name string, class api.SideEffectClass, args json.RawMessage) (json.RawMessage, error) {
	owner, err := traffic.ForRequest(ctx, c.TenantID, c.UserID)
	if err != nil || owner != c || c.Class != traffic.DrillShadow || !class.Valid() {
		return nil, api.ErrForbidden
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	t, _ := s.Definition(name)
	if s.UsesReadTwin(name, class) && defcon.Current() < defcon.SafeReadonly {
		q, err := http.NewRequestWithContext(ctx, http.MethodPost, t.ReadTwin, bytes.NewReader(args))
		if err != nil {
			return nil, api.ErrInvalid
		}
		q.Header.Set("Content-Type", "application/json")
		q.Header.Set("X-Lamp-Traffic-Class", "drill-shadow")
		tr := &http.Transport{DisableKeepAlives: true, DisableCompression: true, DialContext: (&net.Dialer{Timeout: time.Second}).DialContext, MaxResponseHeaderBytes: 8 << 10, TLSClientConfig: twinTLS(q.URL.Hostname(), t.peerPin)}
		defer tr.CloseIdleConnections()
		client := http.Client{Transport: tr, Timeout: 2 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
		resp, err := client.Do(q)
		if err != nil {
			return nil, fmt.Errorf("%w: drill read twin unavailable", api.ErrUnavailable)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("%w: drill read twin rejected request", api.ErrUnavailable)
		}
		raw, err := io.ReadAll(io.LimitReader(resp.Body, maxTwinResult+1))
		if err != nil || len(raw) > maxTwinResult || !json.Valid(raw) {
			return nil, errors.New("invalid drill twin result")
		}
		return raw, nil
	}
	if len(t.Result) > 0 {
		return t.Result, nil
	}
	return json.RawMessage(`{"status":"DRILL_INTERCEPTED","synthetic":true}`), nil
}

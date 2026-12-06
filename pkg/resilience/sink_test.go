package resilience

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
)

func TestShadowSinkBoundsTwinAndNeverRedirects(t *testing.T) {
	c, err := traffic.ForOwner("drill_sink", "drill_subject")
	if err != nil {
		t.Fatal(err)
	}
	var liveHits, twinHits atomic.Int32
	live := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { liveHits.Add(1) }))
	defer live.Close()
	var replacement atomic.Pointer[tls.Config]
	twin := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if replacement.Load() != nil {
			liveHits.Add(1)
			t.Error("replacement business service received a drill request")
		}
		twinHits.Add(1)
		if r.Header.Get("X-Lamp-Traffic-Class") != "drill-shadow" || r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" {
			t.Error("invalid drill provenance or live credentials")
		}
		if r.URL.Path == "/redirect" {
			http.Redirect(w, r, live.URL, http.StatusFound)
			return
		}
		var args struct{ Key string }
		if err := json.NewDecoder(r.Body).Decode(&args); err != nil || args.Key != "sample" {
			t.Errorf("unexpected request: %v", err)
		}
		_, _ = w.Write([]byte("{\"value\":42}"))
	}))
	twin.TLS = &tls.Config{GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) { return replacement.Load(), nil }}
	twin.StartTLS()
	defer twin.Close()
	cfg := ShadowConfig{ReadMode: PassthroughReadonly, Tools: map[string]DrillTool{}}
	for name, path := range map[string]string{"read": "/", "redirect": "/redirect"} {
		cfg.Tools[name] = DrillTool{Parameters: json.RawMessage("{\"type\":\"object\"}"), Effect: api.ReadOnly, ReadTwin: twin.URL + path, ReadTwinSPKISHA256: fmt.Sprintf("%x", sha256.Sum256(twin.Certificate().RawSubjectPublicKeyInfo))}
	}
	sink, err := NewShadowToolSink(cfg)
	if err != nil {
		t.Fatal(err)
	}
	args := json.RawMessage("{\"key\":\"sample\"}")
	for _, class := range []api.SideEffectClass{api.Idempotent, api.ExternalMutation} {
		out, err := sink.Result(t.Context(), c, "read", class, args)
		if err != nil || string(out) != "{\"status\":\"DRILL_INTERCEPTED\",\"synthetic\":true}" {
			t.Fatalf("mutation %s: %s %v", class, out, err)
		}
	}
	if twinHits.Load() != 0 {
		t.Fatal("mutation reached twin")
	}
	out, err := sink.Result(t.Context(), c, "read", api.ReadOnly, args)
	if err != nil || string(out) != "{\"value\":42}" {
		t.Fatalf("read %s: %v", out, err)
	}
	if _, err := sink.Result(t.Context(), c, "redirect", api.ReadOnly, args); !errors.Is(err, api.ErrUnavailable) {
		t.Fatalf("redirect: %v", err)
	}
	liveOwner, _ := traffic.ForOwner("live", "owner")
	if _, err := sink.Result(context.Background(), liveOwner, "read", api.ReadOnly, args); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("live compartment: %v", err)
	}
	// The same IP/port and hostname-valid subject now serve a different key.
	// Peer authentication must fail before even HTTP headers reach its handler.
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	leaf := *twin.Certificate()
	leaf.PublicKey = &key.PublicKey
	leaf.SignatureAlgorithm = x509.ECDSAWithSHA256
	der, err := x509.CreateCertificate(rand.Reader, &leaf, &leaf, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	replacement.Store(&tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}})
	if _, err = sink.Result(t.Context(), c, "read", api.ReadOnly, args); !errors.Is(err, api.ErrUnavailable) {
		t.Fatalf("replaced twin key: %v", err)
	}
	if twinHits.Load() != 2 || liveHits.Load() != 0 {
		t.Fatalf("replaced twin received args: twin=%d business=%d", twinHits.Load(), liveHits.Load())
	}
	replacement.Store(nil)
	ctl, err := defcon.New(defcon.Config{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	restore, err := defcon.Install(ctl)
	if err != nil {
		t.Fatal(err)
	}
	defer restore()
	if err = ctl.Override(t.Context(), defcon.SafeReadonly); err != nil {
		t.Fatal(err)
	}
	if _, err = sink.Result(t.Context(), c, "read", api.ReadOnly, args); err != nil {
		t.Fatal(err)
	}
	if twinHits.Load() != 2 || liveHits.Load() != 0 {
		t.Fatalf("twin=%d live=%d", twinHits.Load(), liveHits.Load())
	}
}

func TestShadowSinkConfigurationIsImmutable(t *testing.T) {
	schema := json.RawMessage("{\"type\":\"object\"}")
	result := json.RawMessage("{\"ok\":true}")
	tool := DrillTool{Parameters: schema, Effect: api.ExternalMutation, Result: result}
	sink, err := NewShadowToolSink(ShadowConfig{Tools: map[string]DrillTool{"write": tool}})
	if err != nil {
		t.Fatal(err)
	}
	schema[0] = '['
	result[0] = '['
	d, _ := sink.Definition("write")
	d.Parameters[0] = '('
	d.Result[0] = '('
	c, _ := traffic.ForOwner("drill_s", "drill_u")
	got, err := sink.Result(t.Context(), c, "write", api.ExternalMutation, nil)
	if !json.Valid(got) || err != nil {
		t.Fatalf("cassette changed %q %v", got, err)
	}
	for _, host := range []string{"https://localhost:80", "http://127.0.0.1:33", "https://127.0.0.1", "https://192.0.2.1:33", "https://user:pass@127.0.0.1:80", "https://127.0.0.1:80/?destination=live"} {
		_, err := NewShadowToolSink(ShadowConfig{ReadMode: PassthroughReadonly, Tools: map[string]DrillTool{"read": {Parameters: json.RawMessage("{}"), Effect: api.ReadOnly, ReadTwin: host, ReadTwinSPKISHA256: strings.Repeat("a", 64)}}})
		if !errors.Is(err, api.ErrForbidden) {
			t.Errorf("accepted twin %q: %v", host, err)
		}
	}
	for _, pin := range []string{"", "abcd", strings.Repeat("A", 64), strings.Repeat("x", 64)} {
		_, err := NewShadowToolSink(ShadowConfig{ReadMode: PassthroughReadonly, Tools: map[string]DrillTool{"read": {Parameters: json.RawMessage("{}"), Effect: api.ReadOnly, ReadTwin: "https://127.0.0.1:443", ReadTwinSPKISHA256: pin}}})
		if !errors.Is(err, api.ErrForbidden) {
			t.Fatal("accepted invalid TLS pin")
		}
	}
}

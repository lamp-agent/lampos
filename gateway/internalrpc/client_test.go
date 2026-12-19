package internalrpc

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/identity"
)

func TestClientOriginAndCredential(t *testing.T) {
	token := strings.Repeat("x", 32)
	for _, origin := range []string{"", "ftp://runtime", "http://user@runtime", "http://runtime/p", "http://runtime?", "http://runtime#"} {
		if _, err := NewClient(origin, token, nil); err == nil {
			t.Errorf("accepted origin %q", origin)
		}
	}
	if _, err := NewClient("http://runtime", token[:31], nil); err == nil {
		t.Error("accepted a short service token")
	}
}

func TestRoleSpecificSigningOnSharedTransport(t *testing.T) {
	keys, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/internal/lamp/runtime/v1/Prewarm" || r.Method != http.MethodPost || r.Header.Get("Content-Type") != "application/json" {
			t.Error("unexpected runtime endpoint")
		}
		var role string
		if DecodeStrict(r.Body, &role) != nil || !VerifyCaller(r, "", keys[identity.Runtime], role) || VerifyCaller(r, "", keys[identity.Runtime], identity.Computerd) {
			t.Error("workload identity did not match the initiating role")
		}
		_ = json.NewEncoder(w).Encode(role)
	}))
	defer server.Close()
	edge, err := NewClient(server.URL+"/", "", keys[identity.Gateway])
	if err != nil {
		t.Fatal(err)
	}
	defer edge.HTTP().CloseIdleConnections()
	realtime := edge.WithAuthority(keys[identity.Realtime])
	if realtime.HTTP() != edge.HTTP() {
		t.Fatal("created a second transport")
	}
	for role, client := range map[string]*Client{identity.Gateway: edge, identity.Realtime: realtime} {
		if got, err := DoJSON[string](t.Context(), client, "Prewarm", role, 64); err != nil || got != role {
			t.Fatalf("reply %q, error %v", got, err)
		}
	}
}

func TestUnaryBoundAndFailure(t *testing.T) {
	token := strings.Repeat("x", 32)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !VerifyCaller(r, token, nil) {
			t.Error("missing service credential")
		}
		switch r.URL.Path {
		case Prefix + "Redirect":
			http.Redirect(w, r, Prefix+"Unexpected", http.StatusTemporaryRedirect)
		case Prefix + "Invalid":
			w.WriteHeader(http.StatusUnprocessableEntity)
			_ = json.NewEncoder(w).Encode(Failure{Code: "invalid_request", Category: fault.ClientInvalid, Status: 400, Field: "private_column"})
		case Prefix + "Oversize":
			w.WriteHeader(http.StatusForbidden)
			_, _ = io.WriteString(w, `{"code":"forbidden"}`+strings.Repeat(" ", 4096))
		case Prefix + "Get":
			_, _ = io.WriteString(w, `"ok" `)
		default:
			t.Error("followed a redirect")
		}
	}))
	defer server.Close()
	c, err := NewClient(server.URL, token, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.HTTP().CloseIdleConnections()
	for _, method := range []string{"Redirect", "Oversize"} {
		var failure Failure
		if _, err := c.Post(t.Context(), method, nil); err == nil || errors.As(err, &failure) {
			t.Errorf("%s returned %v", method, err)
		}
	}
	_, err = c.Post(t.Context(), "Invalid", nil)
	f := fault.Classify(err)
	if !errors.Is(err, api.ErrInvalid) || f.HTTPStatus() != 422 || f.Envelope("").Field != "" {
		t.Errorf("unexpected error projection %+v", f.Envelope(""))
	}
	if got, err := DoJSON[string](t.Context(), c, "Get", nil, 4); err == nil || got != "" {
		t.Errorf("accepted oversized response %q", got)
	}
	if got, err := DoJSON[string](t.Context(), c, "Get", nil, 5); err != nil || got != "ok" {
		t.Errorf("rejected exact limit response %q, %v", got, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := c.Post(ctx, "Get", nil); !errors.Is(err, context.Canceled) {
		t.Errorf("canceled request returned %v", err)
	}
}

func TestRequestAndResponseDecoding(t *testing.T) {
	if _, err := EncodeBounded("ok", 3); !errors.Is(err, api.ErrInvalid) {
		t.Errorf("expected rejection of oversized encoded request, got %v", err)
	}
	var v struct{ Value int }
	const reply = `{"Value":1,"Added":2}`
	if DecodeBounded(strings.NewReader(reply), &v, 64) != nil || v.Value != 1 {
		t.Error("rejected an additional reply field during rolling upgrade")
	}
	if DecodeStrict(strings.NewReader(reply), &v) == nil {
		t.Error("accepted an unknown request field")
	}
	for _, data := range []string{"{} {}", "{} garbage", "{} null"} {
		if DecodeStrict(strings.NewReader(data), &v) == nil || DecodeBounded(strings.NewReader(data), &v, 64) == nil {
			t.Errorf("accepted trailing data in %q", data)
		}
	}
}

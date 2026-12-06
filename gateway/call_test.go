package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"image"
	"image/png"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/quota"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

func TestCallTokenBindingAndExpiry(t *testing.T) {
	s := &service{repo: store.NewMemory(), access: &access{signingKey: []byte("unit-test-signing-key-not-a-production-key")}}
	s.config.RealtimePublicURL = "https://calls.example.test"
	owner := api.Scope{TenantID: "tenant", UserID: "bob"}
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/me/dot/calls", strings.NewReader(`{"mode":"VIDEO_CALL"}`))
	before := time.Now()
	s.callToken(rec, req, owner)
	if rec.Code != http.StatusCreated || rec.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("token HTTP %d", rec.Code)
	}
	var grant callAccess
	if err := json.NewDecoder(rec.Body).Decode(&grant); err != nil {
		t.Fatal(err)
	}
	if grant.SignalingURL != "wss://calls.example.test/v1/realtime/calls/"+grant.CallID {
		t.Fatal(grant.SignalingURL)
	}
	ticket, err := s.access.verify(grant.Token, grant.CallID, before)
	if err != nil || ticket.Owner != owner || !ticket.Vision || ticket.SessionID == "" {
		t.Fatal("invalid claims", err)
	}
	if grant.ExpiresAt.After(time.Now().Add(ticketLifetime)) || grant.ExpiresAt.Before(before.Add(ticketLifetime-time.Second)) {
		t.Fatal("unexpected expiry")
	}
	for _, v := range []struct {
		id string
		at time.Time
	}{{"different-call", before}, {grant.CallID, grant.ExpiresAt}} {
		if _, err := s.access.verify(grant.Token, v.id, v.at); err == nil {
			t.Fatal("accepted invalid ticket binding")
		}
	}
	bad := httptest.NewRecorder()
	s.callToken(bad, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"mode":"VOICE_ONLY","owner":"mallory"}`)), owner)
	if bad.Code != http.StatusBadRequest {
		t.Fatal("accepted caller-supplied owner")
	}
}

func TestDuplexCallWebSocket(t *testing.T) {
	repo := store.NewMemory()
	owner := api.Scope{TenantID: "tenant", UserID: "alice"}
	h, err := engine.NewProfileFixture(engine.Config{
		Store: repo,
		Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
			return providers.Loopback{}, nil
		},
		Realtime: func(context.Context, providers.Role) (providers.RealtimeProvider, error) {
			return providers.Loopback{}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	const apiToken = "call-test-api-bearer"
	cfg := Config{SyncCallContext: true, Principals: []Principal{{TenantID: owner.TenantID, UserID: owner.UserID, TokenEnv: "TEST_PRINCIPAL"}}}
	roles := Roles{Gateway: true, Harness: true, Realtime: true}
	a, err := newAccess(cfg, roles, func(key string) string {
		switch key {
		case "TEST_PRINCIPAL":
			return apiToken
		case "LAMP_CALL_SIGNING_KEY":
			return "call-test-signing-key-longer-than-32-bytes"
		default:
			return ""
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	s := &service{repo: repo, kernel: h, config: cfg, access: a, roles: roles}
	server := httptest.NewServer(s.handler(func() bool {
		return true
	}))
	defer server.Close()
	// Bootstrap through the token endpoint, then use the same wire format as a browser.
	req, err := http.NewRequest(http.MethodPost, server.URL+"/v1/me/dot/calls", strings.NewReader(`{"mode":"VOICE_ONLY"}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+apiToken)
	req.Header.Set("Content-Type", "application/json")
	response, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	var grant callAccess
	err = json.NewDecoder(response.Body).Decode(&grant)
	response.Body.Close()
	if err != nil || response.StatusCode != http.StatusCreated {
		t.Fatal("token request", response.StatusCode, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + grant.SignalingURL
	_, bad, err := websocket.Dial(ctx, wsURL+"-wrong", &websocket.DialOptions{HTTPHeader: http.Header{"Authorization": {"Bearer " + grant.Token}}})
	if err == nil || bad == nil || bad.StatusCode != http.StatusUnauthorized {
		t.Fatal("wrong call ID accepted", err)
	}
	conn, _, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{Subprotocols: []string{callProtocol, ticketPrefix + grant.Token}})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()
	if conn.Subprotocol() != callProtocol {
		t.Fatal("negotiated a secret or unsupported subprotocol")
	}
	audio := []byte{1, 0, 2, 0}
	raw, err := json.Marshal(inboundCallFrame{Type: providers.AudioChunk, Data: audio, MIME: "audio/pcm"})
	if err != nil {
		t.Fatal(err)
	}
	if err = conn.Write(ctx, websocket.MessageText, raw); err != nil {
		t.Fatal(err)
	}
	_, packet, err := conn.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var echo outboundCallFrame
	if err = json.Unmarshal(packet, &echo); err != nil || echo.Type != providers.AudioChunk || !bytes.Equal(echo.Data, audio) || echo.SampleRateHz != 24000 {
		t.Fatal("audio did not roundtrip", echo, err)
	}
	if err = conn.Write(ctx, websocket.MessageText, []byte(`{"type":"transcript.final","text":"forged","role":"user"}`)); err != nil {
		t.Fatal(err)
	}
	_, _, err = conn.Read(ctx)
	if websocket.CloseStatus(err) != websocket.StatusPolicyViolation {
		t.Fatalf("forged event close status %d, err=%v", websocket.CloseStatus(err), err)
	}
	_, primary, err := repo.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	history, err := repo.History(ctx, owner, primary.ID, 0, 10)
	if err != nil || len(history) != 0 {
		t.Fatalf("forged input reached durable history: %v %v", history, err)
	}
}

func TestRealtimeQuotaReportedOnSignalingSocket(t *testing.T) {
	repo := store.NewMemory()
	h, err := engine.NewProfileFixture(engine.Config{
		Store: repo, QuotaLimits: quota.Limits{MaxRunTokens: 100},
		Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
			return providers.Loopback{}, nil
		},
		Realtime: func(context.Context, providers.Role) (providers.RealtimeProvider, error) {
			return nil, errors.New("unexpected provider access")
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.Close)
	s := &service{repo: repo, kernel: h, roles: Roles{Gateway: true, Realtime: true}, access: &access{signingKey: []byte("unit-test-signing-key-not-a-production-key")}}
	server := httptest.NewServer(s.handler(func() bool { return true }))
	defer server.Close()
	owner := api.Scope{TenantID: "tenant", UserID: "alice"}
	rec := httptest.NewRecorder()
	s.callToken(rec, httptest.NewRequest(http.MethodPost, "/v1/me/dot/calls", strings.NewReader(`{"mode":"VOICE_ONLY"}`)), owner)
	var grant callAccess
	if err := json.NewDecoder(rec.Body).Decode(&grant); err != nil || rec.Code != http.StatusCreated {
		t.Fatal(rec.Code, err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ws := "ws" + strings.TrimPrefix(server.URL, "http") + grant.SignalingURL
	conn, _, err := websocket.Dial(ctx, ws, &websocket.DialOptions{Subprotocols: []string{callProtocol, ticketPrefix + grant.Token}})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()
	_, _, err = conn.Read(ctx)
	var closed websocket.CloseError
	if !errors.As(err, &closed) || closed.Code != websocket.StatusPolicyViolation || closed.Reason != "quota_exceeded" {
		t.Fatalf("expected typed quota rejection, got %v", err)
	}
}

func TestWireCallFrameValidation(t *testing.T) {
	var frame bytes.Buffer
	if err := png.Encode(&frame, image.NewGray(image.Rect(0, 0, 1, 1))); err != nil {
		t.Fatal(err)
	}
	video, _ := json.Marshal(inboundCallFrame{Type: providers.VideoFrame, MIME: "image/png", Data: frame.Bytes()})
	if _, err := parseCallFrame(video, providers.Video); err != nil {
		t.Fatal("valid PNG rejected", err)
	}
	if _, err := parseCallFrame(video, providers.Voice); err == nil {
		t.Fatal("video in voice-only call")
	}
	for _, raw := range []string{
		`{"type":"audio.chunk","data":"AQ=="}`,
		`{"type":"audio.chunk","data":"AAAA","sample_rate_hz":16000}`,
		`{"type":"audio.chunk","data":"AAA=","role":"assistant"}`,
		`{"type":"tool.call.ready"}`,
		`{"type":"video.frame","data":"AQID","mime":"image/jpeg"}`,
		`{"type":"response.interrupt","data":"AA=="}`,
		`{"type":"audio.commit"} {}`,
	} {
		if _, err := parseCallFrame([]byte(raw), providers.Video); err == nil {
			t.Errorf("accepted %s", raw)
		}
	}
}

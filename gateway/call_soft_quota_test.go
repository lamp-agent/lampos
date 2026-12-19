package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/calls"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/quota"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

func TestNativeCallSoftQuotaReconcilesUsageAndClosesAfterPlayback(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	type event = map[string]any
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.CloseNow()
		write := func(frames ...event) bool {
			for _, frame := range frames {
				if err := wsjson.Write(ctx, conn, frame); err != nil {
					t.Error(err)
					return false
				}
			}
			return true
		}
		read := func(kind string) event {
			for {
				var frame event
				if err := wsjson.Read(ctx, conn, &frame); err != nil {
					t.Errorf("upstream expected %s: %v", kind, err)
					return nil
				}
				if frame["type"] == kind {
					return frame
				}
				if kind != "input_audio_buffer.append" || frame["type"] != "conversation.item.create" {
					t.Errorf("upstream expected %s, got %v", kind, frame)
					return nil
				}
			}
		}
		setup := read("session.update")
		if setup == nil {
			return
		}
		vad := setup["session"].(map[string]any)["audio"].(map[string]any)["input"].(map[string]any)["turn_detection"].(map[string]any)
		if vad["create_response"] != false || !write(event{"type": "session.updated"}) {
			t.Error("soft quota did not disable autonomous inference")
			return
		}
		for i, outputCap := range []float64{14, 5} {
			if read("input_audio_buffer.append") == nil {
				return
			}
			responseID, itemID := fmt.Sprintf("response-%d", i), fmt.Sprintf("assistant-%d", i)
			if !write(event{"type": "conversation.item.input_audio_transcription.completed", "item_id": fmt.Sprintf("user-%d", i), "transcript": "Hi"}) {
				return
			}
			create := read("response.create")
			if create == nil || create["response"].(map[string]any)["max_output_tokens"] != outputCap {
				t.Errorf("unexpected response reservation %v", create)
				return
			}
			usage := []int{9, 6}[i]
			done := event{"type": "response.done", "response": event{"id": responseID, "status": "completed", "usage": event{"input_tokens": usage - 2, "output_tokens": 2, "total_tokens": usage}}}
			if !write(
				event{"type": "response.created", "response": event{"id": responseID}},
				event{"type": "response.output_audio.delta", "response_id": responseID, "item_id": itemID, "delta": base64.StdEncoding.EncodeToString(make([]byte, 480))},
				event{"type": "response.output_audio.done", "response_id": responseID, "item_id": itemID},
				event{"type": "response.output_audio_transcript.done", "response_id": responseID, "item_id": itemID, "transcript": "Hello"},
				done, done,
			) {
				return
			}
		}
		if _, raw, err := conn.Read(ctx); err == nil {
			t.Errorf("request reached exhausted model: %s", raw)
		}
	}))
	t.Cleanup(upstream.Close)
	policy := quota.Limits{UserDailyTokens: 14}
	ledger, repo := quota.NewMemory(), store.NewMemory()
	owner := api.Scope{TenantID: "tenant", UserID: "owner"}
	models, err := providers.NewRealtimeEndpoints(providers.Config{Endpoints: map[string]providers.Endpoint{
		"native": {Protocol: "openai-realtime", BaseURL: "ws" + strings.TrimPrefix(upstream.URL, "http"), Model: "test", Timeout: 10 * time.Second, MaxConcurrency: 1},
	}}, nil, upstream.Client(), nil)
	if err != nil {
		t.Fatal(err)
	}
	h, err := engine.NewProfileFixture(engine.Config{Store: repo, Quota: ledger, QuotaLimits: policy,
		Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
			return providers.Loopback{}, nil
		},
		Realtime: func(context.Context, providers.Role) (providers.RealtimeProvider, error) {
			return models["native"], nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.Close)
	s := &service{roles: Roles{Gateway: true, Harness: true, Realtime: true}, repo: repo, kernel: h,
		access: &access{keys: []credentials{{owner, sha256.Sum256([]byte("person"))}}, signingKey: []byte(strings.Repeat("s", 32))},
		config: Config{RealtimeSoftQuota: true, SyncCallContext: true},
	}
	handler := s.handler(func() bool { return true })
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	open := func() *websocket.Conn {
		t.Helper()
		res := requestAPI(t, handler, "POST", "/v1/realtime/calls", "person", `{"mode":"VOICE_ONLY"}`, "", 201)
		var grant callAccess
		if err := json.Unmarshal(res.Body.Bytes(), &grant); err != nil {
			t.Fatal(err)
		}
		conn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http")+grant.SignalingURL,
			&websocket.DialOptions{Subprotocols: []string{callProtocol, ticketPrefix + grant.Token}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.CloseNow() })
		return conn
	}
	conn := open()
	for i := range 2 {
		if err := conn.Write(ctx, websocket.MessageBinary, []byte{0, 0}); err != nil {
			t.Fatal(err)
		}
		for {
			var e calls.OutboundFrame
			if err := wsjson.Read(ctx, conn, &e); err != nil {
				t.Fatal(err)
			}
			if e.Type == providers.QuotaExhausted {
				t.Fatal("quota notice preceded playback completion")
			}
			switch e.Type {
			case providers.AudioDone:
				if err := wsjson.Write(ctx, conn, event{"type": "client.playback", "turn_id": e.TurnID, "played_audio_ms": 10}); err != nil {
					t.Fatal(err)
				}
			case providers.TranscriptFinal:
				if e.Role != api.Assistant {
					continue
				}
				if e.TurnID != fmt.Sprintf("assistant-%d", i) || e.Text != "Hello" {
					t.Fatalf("unexpected assistant final: %+v", e)
				}
			}
			if e.Type == providers.TranscriptFinal && e.Role == api.Assistant {
				break
			}
		}
	}
	var notice calls.OutboundFrame
	if err := wsjson.Read(ctx, conn, &notice); err != nil || notice.Type != providers.QuotaExhausted || notice.Text != "quota_exceeded" {
		t.Fatalf("missing quota notice: %+v (%v)", notice, err)
	}
	if _, _, err := conn.Read(ctx); websocket.CloseStatus(err) != websocket.StatusNormalClosure {
		t.Fatalf("expected normal close, got %v", err)
	}
	_, primary, err := repo.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	if history, err := repo.History(ctx, owner, primary.ID, 0, 10); err != nil || len(history) != 4 {
		t.Fatalf("expected both complete turns in primary history: %v (%v)", history, err)
	}
	account := quota.Scope{Tenant: owner.TenantID, User: owner.UserID, Agent: primary.AgentID}
	if err := ledger.Check(ctx, account, quota.Limits{UserDailyTokens: 15}); !errors.Is(err, api.ErrQuotaExceeded) {
		t.Fatalf("actual usage was undercharged: %v", err)
	}
	if err := ledger.Check(ctx, account, quota.Limits{UserDailyTokens: 16}); err != nil {
		t.Fatalf("receipt replay charged extra usage: %v", err)
	}
	if _, _, err := open().Read(ctx); websocket.CloseStatus(err) != websocket.StatusPolicyViolation {
		t.Fatalf("exhausted account opened another native call: %v", err)
	}
}

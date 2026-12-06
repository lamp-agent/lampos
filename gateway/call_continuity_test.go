package gateway

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"image"
	"image/jpeg"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/realtime"
	"github.com/redis/go-redis/v9"
)

func TestManagedCallGatewayAndRoomLifecycle(t *testing.T) { exerciseManagedCall(t, false) }

func TestManagedCallSplitProxyValkey(t *testing.T) { exerciseManagedCall(t, true) }

func exerciseManagedCall(t *testing.T, split bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	repo := store.NewMemory()
	owner := api.Scope{TenantID: "a", UserID: "user"}
	access := &access{keys: []credentials{{owner, sha256.Sum256([]byte("person"))}, {api.Scope{TenantID: "b", UserID: "user"}, sha256.Sum256([]byte("other"))}}, signingKey: []byte(strings.Repeat("s", 32))}
	kernel, err := engine.NewProfileFixture(engine.Config{Store: repo, Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
		return providers.Loopback{}, nil
	}, Realtime: func(context.Context, providers.Role) (providers.RealtimeProvider, error) {
		return providers.Loopback{}, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer kernel.Close()
	const origin = "https://workbench.example.test"
	edge := &service{roles: Roles{Gateway: true, Harness: true, Realtime: true}, repo: repo, kernel: kernel, access: access, config: Config{WorkbenchOrigin: origin, SyncCallContext: true}}
	if split {
		addr := os.Getenv("LAMP_TEST_VALKEY_ADDR")
		if addr == "" {
			addr = os.Getenv("LAMP_TEST_REDIS_ADDR")
		}
		if addr == "" {
			t.Skip("set LAMP_TEST_VALKEY_ADDR for separated call admission")
		}
		client := func() *redis.Client {
			c := redis.NewClient(&redis.Options{Addr: addr})
			t.Cleanup(func() { c.Close() })
			return c
		}
		secret := strings.Repeat("r", 32)
		brain := &service{roles: Roles{Harness: true}, config: Config{internalOnly: true}, repo: repo, internalToken: secret}
		control := httptest.NewServer(brain.handler(func() bool { return true }))
		defer control.Close()
		media := &service{roles: Roles{Realtime: true}, repo: repo, kernel: kernel, access: access, callRooms: realtime.NewRooms(client())}
		back := httptest.NewServer(media.handler(func() bool { return true }))
		defer back.Close()
		rpc, err := newBrainClient(control.URL, secret)
		if err != nil {
			t.Fatal(err)
		}
		edge = &service{roles: Roles{Gateway: true}, access: access, brain: rpc, callRooms: realtime.NewRooms(client()), config: Config{RealtimeURL: back.URL, WorkbenchOrigin: origin, SyncCallContext: true}}
	}
	h := edge.handler(func() bool { return true })
	server := httptest.NewServer(h)
	defer server.Close()
	endpoint := "/v1/realtime/calls"
	requestAPI(t, h, "POST", endpoint, "", `{"mode":"VOICE_ONLY"}`, "", 401)
	res := requestAPI(t, h, "POST", endpoint, "person", `{"mode":"VOICE_ONLY","sync_call_context":false,"binary_audio":true}`, "", 201)
	var grant callAccess
	if err := json.Unmarshal(res.Body.Bytes(), &grant); err != nil || grant.Transport != "websocket" || grant.SyncCallContext == nil || *grant.SyncCallContext || grant.SignalingURL != endpoint+"/"+grant.CallID+"/ws" {
		t.Fatal("invalid grant", err)
	}
	ticket, err := access.verify(grant.Token, grant.CallID, time.Now())
	if err != nil || ticket.Owner != owner || !ticket.Managed || ticket.Sync == nil || *ticket.Sync {
		t.Fatal("ticket bindings", err)
	}
	ws := "ws" + strings.TrimPrefix(server.URL, "http") + grant.SignalingURL
	opts := websocket.DialOptions{Subprotocols: []string{callProtocol, ticketPrefix + grant.Token}, HTTPHeader: http.Header{"Origin": {origin}}}
	bad := opts
	bad.HTTPHeader = http.Header{"Origin": {"https://other.example.test"}}
	if c, r, err := websocket.Dial(ctx, ws, &bad); err == nil || r == nil || r.StatusCode != 403 {
		if c != nil {
			c.CloseNow()
		}
		t.Fatal("unexpected origin acceptance", err)
	}
	c, _, err := websocket.Dial(ctx, ws, &opts)
	if err != nil {
		t.Fatal(err)
	}
	defer c.CloseNow()
	write := func(kind websocket.MessageType, b []byte) {
		t.Helper()
		if err := c.Write(ctx, kind, b); err != nil {
			t.Fatal(err)
		}
	}
	audio := []byte{0xff, 0xd8, 1, 0} // Still PCM even when its first two bytes look like JPEG.
	write(websocket.MessageBinary, audio)
	kind, header, err := c.Read(ctx)
	var metadata outboundCallFrame
	if err != nil || kind != websocket.MessageText || json.Unmarshal(header, &metadata) != nil || metadata.Type != providers.AudioChunk || !metadata.Binary || len(metadata.Data) != 0 {
		t.Fatal("binary audio header", string(header), err)
	}
	kind, echo, err := c.Read(ctx)
	if err != nil || kind != websocket.MessageBinary || !bytes.Equal(echo, audio) {
		t.Fatal("PCM echo", kind, err)
	}
	if c2, r, err := websocket.Dial(ctx, ws, &opts); err == nil || r == nil || r.StatusCode != 409 {
		if c2 != nil {
			c2.CloseNow()
		}
		t.Fatal("duplicate provider admission", err)
	}
	requestAPI(t, h, "DELETE", endpoint+"/"+grant.CallID, "other", "", "", 404)
	requestAPI(t, h, "DELETE", endpoint+"/"+grant.CallID, "person", "", "", 204)
	requestAPI(t, h, "DELETE", endpoint+"/"+grant.CallID, "person", "", "", 204)
	_, _, err = c.Read(ctx)
	if err == nil || ctx.Err() != nil {
		t.Fatal("remote hangup failed", err)
	}
	if c2, r, err := websocket.Dial(ctx, ws, &opts); err == nil || r == nil || r.StatusCode != 409 {
		if c2 != nil {
			c2.CloseNow()
		}
		t.Fatal("ended room restarted", err)
	}
}

func TestCallClientPlaybackAndMode(t *testing.T) {
	p := &callSocketPeer{managed: true, mode: providers.Voice}
	receive := func(input string) (providers.RealtimeEvent, error) {
		return p.receiveManaged(t.Context(), websocket.MessageText, []byte(input))
	}
	for _, tc := range []struct {
		body string
		kind providers.MediaKind
	}{
		{`{"type":"client.set_mode","mode":"VIDEO_CALL"}`, providers.SetMode},
		{`{"type":"client.playback","turn_id":"item","played_audio_ms":40}`, providers.PlaybackAck},
		{`{"type":"client.barge_in","turn_id":"item","played_audio_ms":80}`, providers.Interrupt},
	} {
		e, err := receive(tc.body)
		if err != nil || e.Kind != tc.kind {
			t.Fatal(e, err)
		}
		if e.Kind == providers.Interrupt && (e.Offset != 80*time.Millisecond || e.TurnID != "item") {
			t.Fatal(e)
		}
	}
	if p.mode != providers.Video {
		t.Fatal("video toggle lost")
	}
	for _, input := range []string{`{"type":"client.playback","played_audio_ms":1}`, `{"type":"client.barge_in","played_audio_ms":-1}`, `{"type":"client.set_mode","mode":"unknown"}`, `{"type":"client.playback","turn_id":"item","played_audio_ms":10,"role":"user"}`} {
		if _, err := receive(input); err == nil {
			t.Fatal("accepted", input)
		}
	}
}

func TestCallBinaryJPEGDoesNotConsumeNextAudio(t *testing.T) {
	var frame bytes.Buffer
	if err := jpeg.Encode(&frame, image.NewGray(image.Rect(0, 0, 4, 4)), nil); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		p := &callSocketPeer{conn: conn, mode: providers.Voice, managed: true}
		events := []providers.MediaKind{providers.SetMode, providers.ScreenFrame, providers.AudioChunk}
		for _, want := range events {
			event, err := p.Receive(r.Context())
			if err != nil || event.Kind != want || (want == providers.ScreenFrame && !bytes.Equal(event.Data, frame.Bytes())) {
				t.Errorf("decoded %s, wanted %s: %v", event.Kind, want, err)
				return
			}
		}
		_ = conn.Close(websocket.StatusNormalClosure, "finished")
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()
	for _, part := range []struct {
		kind websocket.MessageType
		data []byte
	}{
		{websocket.MessageText, []byte(`{"type":"client.set_mode","mode":"VIDEO_CALL"}`)},
		{websocket.MessageText, []byte(`{"type":"client.binary","kind":"screen.frame","mime":"image/jpeg"}`)},
		{websocket.MessageBinary, frame.Bytes()},
		{websocket.MessageBinary, []byte{0xff, 0xd8}},
	} {
		if err := conn.Write(ctx, part.kind, part.data); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err = conn.Read(ctx); websocket.CloseStatus(err) != websocket.StatusNormalClosure {
		t.Fatal("incomplete binary image sequence", err)
	}
}

func TestScopedLiveKitCallJWT(t *testing.T) {
	secret := strings.Repeat("k", 32)
	cfg := LiveKitConfig{URL: "wss://rtc.example.test", KeyEnv: "KEY", SecretEnv: "SECRET"}
	signer, err := cfg.signer(func(key string) string {
		if key == "SECRET" {
			return secret
		}
		return "unit-api-key"
	})
	if err != nil {
		t.Fatal(err)
	}
	o := api.Scope{TenantID: "private-tenant", UserID: "private-user"}
	s, _, _, _ := newLiveKitFixture(t, signer)
	rec := httptest.NewRecorder()
	s.createCall(rec, httptest.NewRequest("POST", "/", strings.NewReader(`{"mode":"VIDEO_CALL","transport":"livekit"}`)), o)
	var grant callAccess
	if rec.Code != 201 || json.Unmarshal(rec.Body.Bytes(), &grant) != nil || grant.LiveKit == nil || grant.LiveKit.Token != grant.Token || grant.SignalingURL != cfg.URL {
		t.Fatal("missing LiveKit grant", rec.Code)
	}
	parts := strings.Split(grant.Token, ".")
	if len(parts) != 3 {
		t.Fatal("invalid JWT")
	}
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(strings.Join(parts[:2], ".")))
	signature, _ := base64.RawURLEncoding.DecodeString(parts[2])
	if !hmac.Equal(mac.Sum(nil), signature) {
		t.Fatal("invalid JWT signature")
	}
	var claims struct {
		Iss, Sub string
		Exp      int64
		Video    struct {
			Room                                            string
			RoomJoin, RoomAdmin, RoomCreate, CanPublishData bool
		}
	}
	body, _ := base64.RawURLEncoding.DecodeString(parts[1])
	if json.Unmarshal(body, &claims) != nil || claims.Exp != grant.ExpiresAt.Unix() || len(claims.Sub) != 43 || claims.Iss != "unit-api-key" || claims.Video.Room != "lamp-"+grant.CallID || !claims.Video.RoomJoin || claims.Video.RoomAdmin || claims.Video.RoomCreate || !claims.Video.CanPublishData || claims.Sub == grant.LiveKit.AgentIdentity || strings.Contains(string(body), "private-") {
		t.Fatal("invalid room scope")
	}
}

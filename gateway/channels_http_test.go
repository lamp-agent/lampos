package gateway

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/outbox"
	"github.com/lamp-agent/lampos/api/ownerkeys"
	"github.com/lamp-agent/lampos/gateway/channels"
	"github.com/lamp-agent/lampos/pkg/compliance"
	"github.com/lamp-agent/lampos/pkg/crypto/envelope"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/providers"
	"github.com/redis/go-redis/v9"
)

func TestTelegramChannelPublicIngressAndSignedReply(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	const app, channelID = "fixture-im", "team-bot"
	const secret, providerToken = "fixture_webhook_secret", "1234:fixture_bot_token"
	const passive = `{"message":{"message_id":1,"chat":{"id":-4455,"type":"group"},"from":{"id":100,"first_name":"Casey"},"text":"Passive room note"}}`
	const bot = `{"message":{"message_id":2,"chat":{"id":-4455,"type":"group"},"from":{"id":101,"is_bot":true},"text":"@fixture_bot fake"}}`
	const mention = `{"message":{"message_id":3,"chat":{"id":-4455,"type":"group"},"from":{"id":102,"first_name":"Morgan"},"text":"@fixture_bot hello","entities":[{"type":"mention","offset":0,"length":12}]}}`
	replies := make(chan []byte, 4)
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/bot"+providerToken+"/sendMessage" {
			t.Error("unexpected telegram API request")
			http.Error(w, "unexpected request", 400)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		replies <- body
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	t.Cleanup(provider.Close)
	type capturedReply struct {
		header http.Header
		body   []byte
	}
	signed := make(chan capturedReply, 4)
	var route http.Handler
	receiver := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var capture *capturedReply
		if strings.HasPrefix(r.URL.Path, "/v1/channels/replies/") {
			body, err := io.ReadAll(r.Body)
			if err != nil {
				t.Error(err)
				return
			}
			r.Body = io.NopCloser(bytes.NewReader(body))
			capture = &capturedReply{header: r.Header.Clone(), body: body}
		}
		route.ServeHTTP(w, r)
		if capture != nil {
			signed <- *capture
		}
	}))
	keys, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	routes := map[providers.Role][]string{}
	for _, role := range []providers.Role{providers.Compactor, providers.DotChat, providers.DotRealtime, providers.Judge, providers.MemoryEmbedding, providers.Worker} {
		routes[role] = []string{"loopback"}
	}
	signing := newUUID()
	t.Setenv("LAMP_RUNTIME_TOKEN", "")
	t.Setenv("LAMP_CALL_SIGNING_KEY", newUUID())
	t.Setenv("LAMP_TEST_CHANNEL_APP_KEY", newUUID())
	t.Setenv("LAMP_TEST_CHANNEL_SIGN", signing)
	t.Setenv("LAMP_TEST_CHANNEL_HOOK", secret)
	t.Setenv("LAMP_TEST_CHANNEL_BOT", providerToken)
	configuration := Config{Storage: StorageConfig{Driver: "memory"}, MediaDir: t.TempDir(), CacheTTL: time.Minute,
		authorities: keys, Providers: providers.Config{Routes: routes, Endpoints: map[string]providers.Endpoint{
			"loopback": {Protocol: "loopback", Model: "echo", Timeout: 5 * time.Second, MaxConcurrency: 4},
		}},
		TenantApps: []TenantAppConfig{{ID: app, Name: "Channel fixture", APIKeyEnv: "LAMP_TEST_CHANNEL_APP_KEY", Allowed: []string{api.DefaultAgentID},
			WebhookURL: "http://" + receiver.Listener.Addr().String() + "/v1/channels/replies/" + app, SigningEnv: "LAMP_TEST_CHANNEL_SIGN"}},
		Channels: []channels.Config{{ID: channelID, Provider: "telegram", AppID: app, AgentID: api.DefaultAgentID,
			SecretEnv: "LAMP_TEST_CHANNEL_HOOK", BotTokenEnv: "LAMP_TEST_CHANNEL_BOT", BotName: "fixture_bot", BaseURL: provider.URL}},
	}
	configuration.Durable.PollInterval = 20 * time.Millisecond
	s, err := newService(ctx, configuration, Roles{Gateway: true, Harness: true}, slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.close)
	route = s.handler(func() bool { return true })
	receiver.Start()
	t.Cleanup(receiver.Close)
	const url = "/v1/channels/telegram/" + channelID + "/webhook"
	post := func(path string, body []byte, header http.Header, status int) {
		t.Helper()
		r := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body)).WithContext(ctx)
		r.Header = header.Clone()
		w := httptest.NewRecorder()
		route.ServeHTTP(w, r)
		if w.Code != status {
			t.Fatalf("%s HTTP %d, want %d: %s", path, w.Code, status, w.Body.String())
		}
		if strings.Contains(w.Body.String(), secret) || strings.Contains(w.Body.String(), providerToken) || strings.Contains(w.Body.String(), signing) {
			t.Fatal("provider credential leaked through HTTP response")
		}
	}
	post(url, []byte(passive), http.Header{}, 401)
	telegramHeaders := make(http.Header)
	telegramHeaders.Set("X-Telegram-Bot-Api-Secret-Token", secret)
	post(url, []byte(passive), telegramHeaders, 200)
	post(url, []byte(bot), telegramHeaders, 200)
	post(url, []byte(mention), telegramHeaders, 200)
	post(url, []byte(mention), telegramHeaders, 200)
	var sent capturedReply
	select {
	case sent = <-signed:
	case <-ctx.Done():
		t.Fatal("signed outbox reply was not delivered")
	}
	var event wire.Event
	if err := json.Unmarshal(sent.body, &event); err != nil || event.Type != "run.completed" || event.TriggerExternalMessageID != "im-"+channelDigest("3") {
		t.Fatalf("unexpected signed run notification: %s", sent.body)
	}
	select {
	case raw := <-replies:
		var payload struct {
			Room int64  `json:"chat_id"`
			Text string `json:"text"`
		}
		if err := json.Unmarshal(raw, &payload); err != nil || payload.Room != -4455 || !strings.Contains(payload.Text, "hello") {
			t.Fatalf("unexpected provider reply: %s", raw)
		}
	case <-ctx.Done():
		t.Fatal("provider did not receive reply")
	}
	path := "/v1/channels/replies/" + app
	post(path, sent.body, http.Header{}, 401)
	post(path, sent.body, sent.header, 204)
	delegated := event
	delegated.ID, delegated.SessionID = newUUID(), newUUID()
	delegatedBody, err := json.Marshal(delegated)
	if err != nil {
		t.Fatal(err)
	}
	mac := hmac.New(sha256.New, []byte(signing))
	_, _ = mac.Write(delegatedBody)
	delegatedHeader := sent.header.Clone()
	delegatedHeader.Set("X-Lamp-Signature-256", "sha256="+hex.EncodeToString(mac.Sum(nil)))
	delegatedHeader.Set("X-Lamp-Event-ID", delegated.ID)
	post(path, delegatedBody, delegatedHeader, 204)
	if len(replies) != 0 {
		t.Fatal("a replayed or delegated reply sent an extra provider message")
	}
	owner := s.channels.bindings[channelID].owner("-4455")
	history, err := s.repo.History(ctx, owner, event.SessionID, 0, 10)
	if err != nil || len(history) != 3 || history[0].Participant == nil || history[1].Participant == nil ||
		history[0].Participant.ActorID != "100" || history[1].Participant.ActorID != "102" || history[2].Role != api.Assistant {
		t.Fatalf("expected attributed group history and one assistant answer: events=%+v err=%v", history, err)
	}
}

func TestChannelDeliveryResumesAcknowledgedParts(t *testing.T) {
	state := channelState{}
	owner := api.Scope{TenantID: "app.fixture", UserID: "room-owner"}
	event := newUUID()
	calls := [3]int{}
	backendFailure := errors.New("retryable provider rejection")
	deliver := func() error {
		return state.deliver(t.Context(), owner, event, time.Now, func() error {
			for part := range calls {
				if err := state.deliverPart(t.Context(), owner, event, part, time.Now, func() error {
					calls[part]++
					if part == 1 && calls[part] == 1 {
						return backendFailure
					}
					return nil
				}); err != nil {
					return err
				}
			}
			return nil
		})
	}
	if err := deliver(); !errors.Is(err, backendFailure) {
		t.Fatalf("first delivery did not report provider rejection: %v", err)
	}
	if err := deliver(); err != nil {
		t.Fatalf("delivery did not resume: %v", err)
	}
	if err := deliver(); err != nil || calls != [3]int{1, 2, 1} {
		t.Fatalf("replay resent acknowledged parts: calls=%v, err=%v", calls, err)
	}
}

func TestChannelRedisCredentialErasure(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	addr := edgeTestValkey(t)
	cache := redis.NewClient(&redis.Options{Addr: addr})
	defer cache.Close()
	keys, err := envelope.NewLocal("fixture", map[string][]byte{"fixture": bytes.Repeat([]byte{93}, 32)})
	if err != nil {
		t.Fatal(err)
	}
	state := channelState{redis: cache, keys: keys}
	owner := api.Scope{TenantID: "app.test-channel", UserID: newUUID()}
	foreign := api.Scope{TenantID: owner.TenantID, UserID: newUUID()}
	now := time.Now()
	const room, message = "test-room", "test-interaction"
	target := channels.Target{Room: room, Credential: "fixture-credential-never-stored-in-plaintext"}
	key := channelStateKey(owner, "target", room, message)
	foreignKey := channelStateKey(foreign, "target", room, message)
	defer cache.Del(context.Background(), key, foreignKey, ownerkeys.ErasureFence(owner))
	for _, scope := range []api.Scope{owner, foreign} {
		if err := state.recordTarget(ctx, scope, room, message, target, now, time.Minute); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := cache.Get(ctx, key).Result()
	if err != nil || strings.Contains(raw, target.Credential) {
		t.Fatalf("credential was not protected in shared state: %v", err)
	}
	if _, err := envelope.Open(ctx, keys, envelope.Context("channel-reply:v1", foreignKey), []byte(raw)); err == nil {
		t.Fatal("another owner could decrypt the credential")
	}
	if got, present, err := state.target(ctx, owner, room, message, now, true); err != nil || !present || got != target {
		t.Fatal("owner-scoped credential was unavailable")
	}
	if err := compliance.EraseCache(ctx, nil, cache, owner); err != nil {
		t.Fatal(err)
	}
	if _, present, err := state.target(ctx, owner, room, message, now, true); err != nil || present {
		t.Fatal("erasure retained the channel credential")
	}
	if err := state.recordTarget(ctx, owner, room, message, target, now, time.Minute); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("post-erasure write was not fenced: %v", err)
	}
	if got, present, err := state.target(ctx, foreign, room, message, now, true); err != nil || !present || got != target {
		t.Fatal("erasure affected a separate owner")
	}
}

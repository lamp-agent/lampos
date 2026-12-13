package gateway

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/outbox"
	"github.com/lamp-agent/lampos/api/ownerkeys"
	"github.com/lamp-agent/lampos/gateway/channels"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/store"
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
	var declineNext atomic.Bool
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
		if declineNext.Swap(false) {
			// HTTP 200 with a Telegram rejection is still a failed delivery.
			_, _ = io.WriteString(w, `{"ok":false}`)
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
		Channels: []channels.Config{{ID: channelID, Provider: "telegram", AppID: app, AgentID: api.DefaultAgentID, ProactiveNotifications: true,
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

	// Use the actual runtime publication and dispatcher. Pulse has no causal
	// IM message, so looking it up in a per-message cache would drop the update.
	declineNext.Store(true)
	input, err := json.Marshal(engine.RunInput{Text: "Check the private fixture.", Events: json.RawMessage(`[{"private":"never-forward"}]`),
		Participant: &api.Participant{ActorID: "102", ActorType: "HUMAN", DisplayName: "Morgan"}})
	if err != nil {
		t.Fatal(err)
	}
	run, err := s.runs.CreateRun(ctx, store.Run{ID: newUUID(), Owner: owner, SessionID: event.SessionID, Mode: "immediate",
		Origin: store.OriginProactiveEventBatch, Input: input, Overrides: json.RawMessage(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	s.kernel.Scheduler().Wake()
	var update capturedReply
	select {
	case update = <-signed:
	case <-ctx.Done():
		t.Fatal("no signed proactive event")
	}
	var pulse wire.Event
	if err := json.Unmarshal(update.body, &pulse); err != nil || pulse.Type != "proactive.message" || pulse.TriggerExternalMessageID != "" || pulse.RunID != run.ID {
		t.Fatalf("unexpected proactive event type=%q, run=%q: %v", pulse.Type, pulse.RunID, err)
	}
	if declineNext.Load() {
		t.Fatal("provider was not called for proactive event")
	}
	select {
	case retry := <-signed:
		if retry.header.Get("X-Lamp-Event-ID") != pulse.ID {
			t.Fatal("provider retry did not preserve the delivery identity")
		}
	case <-ctx.Done():
		t.Fatal("provider refusal was acknowledged as delivered")
	}
	select {
	case raw := <-replies:
		var message struct {
			Room int64  `json:"chat_id"`
			Text string `json:"text"`
		}
		if json.Unmarshal(raw, &message) != nil || message.Room != -4455 || message.Text != "A scheduled update is ready in LampOS." {
			t.Fatal("wrong destination or externally influenced notice")
		}
	default:
		t.Fatal("proactive publication acknowledged without provider receipt")
	}
	post(path, update.body, update.header, 204)
	if len(replies) != 0 {
		t.Fatal("duplicate proactive delivery")
	}
	// A valid signature alone cannot authorize an ordinary run as a scheduled notification.
	pulse.ID, pulse.RunID = newUUID(), event.RunID
	invalid, _ := json.Marshal(pulse)
	mac.Reset()
	_, _ = mac.Write(invalid)
	header := update.header.Clone()
	header.Set("X-Lamp-Signature-256", "sha256="+hex.EncodeToString(mac.Sum(nil)))
	header.Set("X-Lamp-Event-ID", pulse.ID)
	post(path, invalid, header, http.StatusForbidden)
	if len(replies) != 0 {
		t.Fatal("ordinary run posed as a scheduled notification")
	}
}

func TestProactiveRoomLeaseAndClaimFence(t *testing.T) {
	ctx, now := t.Context(), time.Now()
	owner := api.Scope{TenantID: "app.test", UserID: "room-owner"}
	state := &channelState{}
	if err := state.rememberRoom(ctx, owner, "session", "room", "thread", now); err != nil {
		t.Fatal(err)
	}
	if err := state.rememberRoom(ctx, owner, "session", "room", "different", now); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("route was silently replaced: %v", err)
	}
	if err := state.rememberRoom(ctx, owner, "session", "room", "thread", now.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	target, present, err := state.target(ctx, owner, "session", "", now.Add(channelReplyTTL), false)
	if err != nil || !present || target != (channels.Target{Room: "room", Thread: "thread"}) {
		t.Fatalf("renewed room unavailable: %v", err)
	}
	if _, present, _ := state.target(ctx, owner, "session", "", now.Add(channelReplyTTL+time.Hour), false); present {
		t.Fatal("expired room remained available")
	}
	if err := state.deliver(ctx, owner, "stale", func() time.Time { return now }, func() error {
		now = now.Add(time.Minute)
		return nil
	}); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("expired claim was acknowledged as delivered: %v", err)
	}
}

func TestWhatsAppBatchAndEmailReplyChainAtGateway(t *testing.T) {
	const app = "fixture-im"
	env := map[string]string{
		"VERIFY": "subscribe-token", "META": "meta-app-key", "MAIL": "mail-relay-key",
		"BOT": "access-token", "SIGN": newUUID(),
	}
	submitted := make(chan workbenchRequest, 4)
	runtime := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case brainPrefix + "TenantAppPolicy":
			writeJSON(w, 200, appPolicy{ID: app, Allowed: []string{api.DefaultAgentID}})
		case brainPrefix + "Workbench":
			var q workbenchRequest
			if err := json.NewDecoder(r.Body).Decode(&q); err != nil || q.External == nil || q.Action != "interactive.submit" {
				http.Error(w, "invalid runtime submission", 400)
				return
			}
			submitted <- q
			writeJSON(w, 200, workbenchReply{Receipt: &store.IngressReceipt{}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer runtime.Close()
	brain, err := newBrainClient(runtime.URL, newUUID())
	if err != nil {
		t.Fatal(err)
	}
	relayed := make(chan map[string]string, 2)
	relay := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		var reply map[string]string
		if err != nil || json.Unmarshal(body, &reply) != nil || r.URL.Path != "/reply/" ||
			r.Header.Get("Authorization") != "Bearer "+env["BOT"] || !channels.VerifySignature(r.Header, "X-Lamp-Signature-256", env["MAIL"], body) {
			http.Error(w, "invalid relay delivery", 400)
			return
		}
		relayed <- reply
		w.WriteHeader(204)
	}))
	defer relay.Close()
	c := channels.Config{ID: "phone", AppID: app, AgentID: api.DefaultAgentID, Provider: "whatsapp", PhoneNumberID: "321",
		SecretEnv: "VERIFY", AppSecretEnv: "META", BotTokenEnv: "BOT", ReplySigningSecretEnv: "SIGN"}
	mail := channels.Config{ID: "inbox", AppID: app, AgentID: api.DefaultAgentID, Provider: "email", BaseURL: relay.URL + "/reply/",
		SecretEnv: "MAIL", BotTokenEnv: "BOT", ReplySigningSecretEnv: "SIGN"}
	gw := &service{roles: Roles{Gateway: true}, config: Config{Channels: []channels.Config{c, mail}}, brain: brain}
	if err := gw.initChannels(func(name string) string { return env[name] }); err != nil {
		t.Fatal(err)
	}
	handler := gw.handler(func() bool { return true })
	const whatsappPath = "/v1/channels/whatsapp/phone/webhook"
	const emailPath = "/v1/channels/email/inbox/inbound"
	challenge := requestAPI(t, handler, "GET", whatsappPath+"?hub.mode=subscribe&hub.verify_token=subscribe-token&hub.challenge=12345", "", "", "", 200)
	if challenge.Body.String() != "12345" || challenge.Header().Get("Cache-Control") != "no-store" {
		t.Fatal("incorrect webhook challenge response")
	}
	requestAPI(t, handler, "GET", whatsappPath+"?hub.mode=subscribe&hub.verify_token=wrong&hub.challenge=12345", "", "", "", 401)
	requestAPI(t, handler, "GET", "/v1/channels/whatsapp/inbox/webhook", "", "", "", 404)
	post := func(path, header, key, body string) {
		t.Helper()
		mac := hmac.New(sha256.New, []byte(key))
		io.WriteString(mac, body)
		r := httptest.NewRequest("POST", path, strings.NewReader(body))
		r.Header.Set(header, "sha256="+hex.EncodeToString(mac.Sum(nil)))
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != 200 {
			t.Fatalf("%s HTTP %d: %s", path, w.Code, w.Body.String())
		}
	}
	post(whatsappPath, "X-Hub-Signature-256", env["META"], `{"object":"whatsapp_business_account","entry":[{"changes":[{
		"field":"messages","value":{"metadata":{"phone_number_id":"321"},"messages":[
		{"from":"1234","id":"m1","type":"text","text":{"body":"first"}},
		{"from":"1234","id":"m2","type":"text","text":{"body":"second"}}]}}]}]}`)
	post(emailPath, "X-Lamp-Signature-256", env["MAIL"], `{"message_id":"a","from":"pat@example.org","to":"bot@example.org","subject":"News","text":"initial"}`)
	post(emailPath, "X-Lamp-Signature-256", env["MAIL"], `{"message_id":"b","in_reply_to":"a","from":"pat@example.org","to":"bot@example.org","subject":"Updated","text":"follow-up"}`)
	if len(submitted) != 4 {
		t.Fatalf("runtime received %d submissions, want 4", len(submitted))
	}
	first, second, initial, follow := <-submitted, <-submitted, <-submitted, <-submitted
	if first.Input.Text != "first" || second.Input.Text != "second" || first.External.ExternalSessionKey != second.External.ExternalSessionKey ||
		first.OperationID == second.OperationID || initial.External.ExternalSessionKey != follow.External.ExternalSessionKey || initial.Owner == second.Owner {
		t.Fatal("gateway lost batch ordering, channel isolation or mail thread identity")
	}
	event := wire.Event{ID: newUUID(), AppID: app, AgentID: api.DefaultAgentID, Type: "run.completed",
		SessionID:          store.ExternalSessionID(app, api.DefaultAgentID, follow.External.ExternalSessionKey),
		ExternalSessionKey: follow.External.ExternalSessionKey, TriggerExternalMessageID: follow.OperationID, Payload: json.RawMessage(`{"text":"reply"}`)}
	body, err := json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	mac := hmac.New(sha256.New, []byte(env["SIGN"]))
	mac.Write(body)
	for range 2 {
		r := httptest.NewRequest("POST", "/v1/channels/replies/"+app, bytes.NewReader(body))
		r.Header.Set("X-Lamp-Event-ID", event.ID)
		r.Header.Set("X-Lamp-Signature-256", "sha256="+hex.EncodeToString(mac.Sum(nil)))
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != 204 {
			t.Fatalf("outbox HTTP %d: %s", w.Code, w.Body.String())
		}
	}
	if len(relayed) != 1 {
		t.Fatalf("relay received %d replies, want 1", len(relayed))
	}
	reply := <-relayed
	if reply["in_reply_to"] != "b" || reply["subject"] != "Re: Updated" || reply["text"] != "reply" ||
		reply["to"] != "pat@example.org" || follow.External.ExternalSessionKey != "im.inbox."+follow.Owner.UserID+"."+channelDigest(reply["thread_id"]) {
		t.Fatalf("incorrect relay reply: %+v", reply)
	}
}

func TestChannelRegistryScopesSharedSigningSecrets(t *testing.T) {
	env := map[string]string{"VERIFY": "first-token", "OTHER_VERIFY": "another-token", "META": "shared-signing-key", "BOT": "bearer-token"}
	lookup := func(name string) string { return env[name] }
	a := channels.Config{ID: "phone-a", Provider: "whatsapp", AppID: "app-a", AgentID: api.DefaultAgentID,
		PhoneNumberID: "1234", SecretEnv: "VERIFY", AppSecretEnv: "META", BotTokenEnv: "BOT"}
	b := a
	b.ID, b.AppID, b.SecretEnv = "phone-b", "app-b", "OTHER_VERIFY"
	if _, err := channels.NewRegistry([]channels.Config{a, b}, lookup); err == nil {
		t.Fatal("accepted duplicate signing key and phone ID across applications")
	}
	b.PhoneNumberID = "4321"
	if _, err := channels.NewRegistry([]channels.Config{a, b}, lookup); err != nil {
		t.Fatalf("distinct signed phone IDs: %v", err)
	}
	a.Provider, a.BaseURL = "email", "https://example.org/reply"
	b.Provider, b.BaseURL, b.SecretEnv = "email", a.BaseURL, a.SecretEnv
	if _, err := channels.NewRegistry([]channels.Config{a, b}, lookup); err == nil {
		t.Fatal("accepted duplicate email signing keys across applications")
	}
}

func TestEmailReplyArrivingBeforeParentStaysInRoom(t *testing.T) {
	state := channelState{}
	owner := api.Scope{TenantID: "app.fixture", UserID: "room-owner"}
	now := time.Now()
	child := channels.Message{ID: "second", Thread: "first", EmailParentID: "first"}
	parent := channels.Message{ID: "first", Thread: "normalized-subject"}
	for _, m := range []channels.Message{child, parent, child} {
		if thread, err := state.emailThread(t.Context(), owner, m, now); err != nil || thread != "first" {
			t.Fatalf("message %s moved rooms: %s, %v", m.ID, thread, err)
		}
	}
	other := api.Scope{TenantID: owner.TenantID, UserID: "other-room"}
	if thread, err := state.emailThread(t.Context(), other, parent, now); err != nil || thread != parent.Thread {
		t.Fatal("a different mailbox reused the reply's thread")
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

func TestChannelApprovalAcrossRuntime(t *testing.T) {
	for _, provider := range []string{"telegram", "slack", "feishu"} {
		t.Run(provider, func(t *testing.T) { checkChannelApproval(t, provider) })
	}
}

func checkChannelApproval(t *testing.T, providerName string) {
	ctx := t.Context()
	const app, secret, bot = "test-app", "fixture_callback_secret", "123:fixture_token"
	room, thread, foreignRoom, otherThread := "-321", "34", "-999", "56"
	switch providerName {
	case "slack":
		room, thread, foreignRoom, otherThread = "C34", "34.0", "C999", "56.0"
	case "feishu":
		room, thread, foreignRoom, otherThread = "oc_room", "", "oc_foreign", ""
	}
	const actor = "101"
	const otherActor = "102"
	providerMessages := make(chan []byte, 2)
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		providerMessages <- raw
		_, _ = io.WriteString(w, `{"ok":true,"code":0}`)
	}))
	defer provider.Close()
	t.Setenv("TEST_CHANNEL_SECRET", secret)
	t.Setenv("TEST_BOT_TOKEN", bot)
	signing := newUUID()
	t.Setenv("TEST_CHANNEL_REPLY_SECRET", signing)
	cfg := channels.Config{ID: "test-bot", Provider: providerName, AppID: app, AgentID: api.DefaultAgentID,
		BaseURL: provider.URL, BotName: "test_bot", SecretEnv: "TEST_CHANNEL_SECRET", BotTokenEnv: "TEST_BOT_TOKEN",
		ReplySigningSecretEnv: "TEST_CHANNEL_REPLY_SECRET"}

	if providerName == "feishu" {
		cfg.EncryptKeyEnv = "TEST_FEISHU_KEY"
		t.Setenv(cfg.EncryptKeyEnv, "fixture_encrypt_key")
	}
	repo := store.NewMemory()
	rt := &service{roles: Roles{Harness: true}, repo: repo, runs: repo,
		config: Config{internalOnly: true}, internalToken: newUUID(),
		tenantApps: &tenantAppRegistry{apps: map[string]tenantApp{app: {appPolicy: appPolicy{ID: app, Allowed: []string{api.DefaultAgentID}}, settings: TenantAppConfig{Status: "ACTIVE"}}}}}
	ready := func() bool { return true }
	backend := httptest.NewServer(rt.handler(ready))
	defer backend.Close()
	brain, err := newBrainClient(backend.URL, rt.internalToken)
	if err != nil {
		t.Fatal(err)
	}
	gw := &service{roles: Roles{Gateway: true}, config: Config{Channels: []channels.Config{cfg}}, brain: brain}
	if err := gw.initChannels(os.Getenv); err != nil {
		t.Fatal(err)
	}
	handler := gw.handler(ready)
	b := gw.channels.bindings[cfg.ID]
	owner := b.owner(room)
	key := "im." + cfg.ID + "." + owner.UserID + "." + channelDigest(thread)
	msgID := "im-" + channelDigest("first-message")
	msg := store.ExternalMessage{AppID: app, AgentID: cfg.AgentID, Owner: owner, ExternalSessionKey: key,
		ExternalMessageID: msgID, UpsertSession: true, Text: "review this write", Topology: "GROUP",
		Participant: api.Participant{ActorID: actor, ActorType: "HUMAN", DisplayName: "Pat"}}
	receipt, err := repo.Ingress(ctx, msg)
	if err != nil {
		t.Fatal(err)
	}
	msg.DeliveryMode, msg.ExternalMessageID, msg.Participant.ActorID = store.IngestOnly, "second-message", otherActor
	if _, err := repo.Ingress(ctx, msg); err != nil {
		t.Fatal(err)
	}
	if err := gw.channels.state.recordTarget(ctx, owner, key, msgID, channels.Target{Room: room, Thread: thread}, time.Now(), time.Hour); err != nil {
		t.Fatal(err)
	}
	var event wire.Event
	repo.SetWebhookCapture(func(e wire.Event) { event = e })
	park := func(call string) {
		t.Helper()
		claimed, err := repo.ClaimRun(ctx, "test-worker", time.Minute)
		if err != nil || claimed == nil || claimed.ID != receipt.RunID {
			t.Fatalf("claim: %+v %v", claimed, err)
		}
		i := store.Interaction{Kind: store.InteractionHITL, InteractionID: newUUID(), CallID: call, ToolName: "gmail_send_message",
			ProposedArgs: json.RawMessage(`{"body":"private-message"}`), AllowedDecisions: []string{store.Approve, store.Reject}}
		checkpoint, _ := json.Marshal(map[string]any{"interaction": i})
		if _, err := repo.CommitRunStep(ctx, *claimed, store.RunStep{Status: store.RunWaitingApproval, Checkpoint: checkpoint}); err != nil {
			t.Fatal(err)
		}
		if event.Type != "interaction.hitl_required" {
			t.Fatal("missing approval outbox event")
		}
	}
	post := func(path string, body []byte, headers http.Header, want int) {
		t.Helper()
		r := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body)).WithContext(ctx)
		r.Header = headers.Clone()
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != want {
			t.Fatalf("%s HTTP %d, want %d: %s", path, w.Code, want, w.Body.String())
		}
	}
	sendCard := func() (approve, reject string) {
		t.Helper()
		raw, _ := json.Marshal(event)
		mac := hmac.New(sha256.New, []byte(signing))
		mac.Write(raw)
		headers := http.Header{}
		headers.Set("X-Lamp-Signature-256", "sha256="+hex.EncodeToString(mac.Sum(nil)))
		headers.Set("X-Lamp-Event-ID", event.ID)
		for range 2 {
			post("/v1/channels/replies/"+app, raw, headers, 204)
		}
		if len(providerMessages) != 1 {
			t.Fatalf("expected one provider prompt, got %d", len(providerMessages))
		}
		body := <-providerMessages
		if !bytes.Contains(body, []byte("gmail_send_message")) || bytes.Contains(body, []byte("private-message")) {
			t.Fatal("invalid interactive prompt")
		}
		return channelApprovalButtons(t, providerName, body)
	}
	callback := func(roomID, actorID, threadID, label, data string, status int) {
		t.Helper()
		body, headers := channelCallbackRequest(providerName, secret, roomID, actorID, threadID, label, data)
		post("/v1/channels/"+providerName+"/test-bot/"+channels.ValidPath(providerName), []byte(body), headers, status)
	}
	park("first-call")
	approve, reject := sendCard()
	callback(foreignRoom, actor, thread, "approve", approve, 404)
	callback(room, otherActor, thread, "approve", approve, 403)
	if otherThread != "" {
		callback(room, actor, otherThread, "approve", approve, 403)
	}
	callback(room, actor, thread, "approve", approve, 200)
	callback(room, actor, thread, "approve", approve, 409)
	park("second-call")
	callback(room, actor, thread, "reject", reject, 409)
	_, reject = sendCard()
	callback(room, actor, thread, "reject", reject, 200)
	run, err := repo.GetRun(ctx, owner, receipt.RunID)
	if err != nil || run.Status != store.RunQueued {
		t.Fatalf("expected run to resume, status %v error %v", run.Status, err)
	}
	var saved struct {
		Decision store.InteractionDecision `json:"interaction_decision"`
	}
	if err := json.Unmarshal(run.Checkpoint, &saved); err != nil || saved.Decision.CallID != "second-call" || saved.Decision.Decision != store.Reject {
		t.Fatal("incorrect decision persisted")
	}
}

func channelApprovalButtons(t *testing.T, provider string, raw []byte) (string, string) {
	t.Helper()
	switch provider {
	case "telegram":
		var msg struct {
			Markup struct {
				Rows [][]struct {
					Value string `json:"callback_data"`
				} `json:"inline_keyboard"`
			} `json:"reply_markup"`
		}
		if json.Unmarshal(raw, &msg) == nil && len(msg.Markup.Rows) == 1 && len(msg.Markup.Rows[0]) == 2 {
			return msg.Markup.Rows[0][0].Value, msg.Markup.Rows[0][1].Value
		}
	case "slack":
		var msg struct {
			Blocks []struct{ Elements []struct{ Value string } }
		}
		if json.Unmarshal(raw, &msg) == nil && len(msg.Blocks) == 2 && len(msg.Blocks[1].Elements) == 2 {
			return msg.Blocks[1].Elements[0].Value, msg.Blocks[1].Elements[1].Value
		}
	case "feishu":
		var msg struct{ Content string }
		var card struct {
			Elements []struct {
				Actions []struct{ Value struct{ Approval string } }
			}
		}
		if json.Unmarshal(raw, &msg) == nil && json.Unmarshal([]byte(msg.Content), &card) == nil && len(card.Elements) == 2 && len(card.Elements[1].Actions) == 2 {
			return card.Elements[1].Actions[0].Value.Approval, card.Elements[1].Actions[1].Value.Approval
		}
	}
	t.Fatal("missing approval buttons")
	return "", ""
}

func channelCallbackRequest(provider, secret, room, actor, thread, label, value string) (string, http.Header) {
	headers := http.Header{}
	stamp := fmt.Sprint(time.Now().Unix())
	var body string
	switch provider {
	case "telegram":
		body = fmt.Sprintf(`{"callback_query":{"id":"5555","from":{"id":%s,"is_bot":false},"message":{"from":{"is_bot":true,"username":"test_bot","id":123},"message_id":3,"message_thread_id":%s,"chat":{"id":%s,"type":"supergroup"}},"data":%q}}`, actor, thread, room, value)
		headers.Set("X-Telegram-Bot-Api-Secret-Token", secret)
	case "slack":
		event := fmt.Sprintf(`{"type":"block_actions","user":{"id":%q},"channel":{"id":%q},"message":{"thread_ts":%q,"ts":"55.0"},"actions":[{"type":"button","action_id":%q,"value":%q}]}`, actor, room, thread, label, value)
		body = url.Values{"payload": {event}}.Encode()
		mac := hmac.New(sha256.New, []byte(secret))
		io.WriteString(mac, "v0:"+stamp+":"+body)
		headers.Set("X-Slack-Signature", "v0="+hex.EncodeToString(mac.Sum(nil)))
		headers.Set("X-Slack-Request-Timestamp", stamp)
		headers.Set("Content-Type", "application/x-www-form-urlencoded")
	case "feishu":
		body = fmt.Sprintf(`{"header":{"event_type":"card.action.trigger"},"event":{"operator":{"open_id":%q},"context":{"open_chat_id":%q,"open_message_id":"om_55"},"action":{"tag":"button","value":{"approval":%q}}}}`, actor, room, value)
		nonce := "fixture-nonce"
		signature := sha256.Sum256([]byte(stamp + nonce + "fixture_encrypt_key" + body))
		headers.Set("X-Lark-Signature", hex.EncodeToString(signature[:]))
		headers.Set("X-Lark-Request-Timestamp", stamp)
		headers.Set("X-Lark-Request-Nonce", nonce)
	}
	return body, headers
}

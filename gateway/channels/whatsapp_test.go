package channels

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"
)

func testWhatsApp(t *testing.T, base, appSecretEnv string) *whatsapp {
	t.Helper()
	env := map[string]string{"VERIFY": "verify-token", "APP": "app-secret", "BEARER": "access-token"}
	a, err := newWhatsApp(Config{PhoneNumberID: "12345", SecretEnv: "VERIFY", AppSecretEnv: appSecretEnv, BotTokenEnv: "BEARER", BaseURL: base}, func(k string) string { return env[k] })
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func signedWhatsApp(secret, body string) http.Header {
	h := hmac.New(sha256.New, []byte(secret))
	h.Write([]byte(body))
	headers := make(http.Header)
	headers.Set("X-Hub-Signature-256", "sha256="+hex.EncodeToString(h.Sum(nil)))
	return headers
}

func TestWhatsAppVerifyChallenge(t *testing.T) {
	a := testWhatsApp(t, "", "APP")
	const valid = "hub.mode=subscribe&hub.verify_token=verify-token&hub.challenge=876543"
	query, _ := url.ParseQuery(valid)
	if challenge, err := a.VerifyChallenge(query); err != nil || challenge != "876543" {
		t.Fatalf("challenge = %q, err = %v", challenge, err)
	}
	for _, tc := range []struct {
		raw  string
		want error
	}{
		{strings.ReplaceAll(valid, "subscribe", "publish"), ErrUnauthorized},
		{strings.ReplaceAll(valid, "verify-token", "app-secret"), ErrUnauthorized},
		{valid + "&hub.verify_token=bad", ErrUnauthorized},
		{valid + "&hub.challenge=other", ErrInvalid},
		{strings.ReplaceAll(valid, "876543", ""), ErrInvalid},
	} {
		query, _ := url.ParseQuery(tc.raw)
		if got, err := a.VerifyChallenge(query); !errors.Is(err, tc.want) || got != "" {
			t.Errorf("invalid challenge returned %q, %v", got, err)
		}
	}
}

const whatsappBody = `{
	"object": "whatsapp_business_account",
	"entry": [{"changes": [{"field":"messages","value": {
		"metadata": {"display_phone_number":"+1 (800) 555-0100","phone_number_id":"12345"},
		"contacts":[{"wa_id":"15550123","profile":{"name":"Ada"}}],
		"messages":[{"from":"15550123","id":"wamid.A","type":"text","text":{"body":"One"}}]
	}}]}]
}`

func TestWhatsAppDecodeAuthentication(t *testing.T) {
	a := testWhatsApp(t, "", "APP")
	duplicate := signedWhatsApp("app-secret", whatsappBody)
	duplicate.Add("X-Hub-Signature-256", duplicate.Get("X-Hub-Signature-256"))
	for _, headers := range []http.Header{nil, duplicate, signedWhatsApp("verify-token", whatsappBody), signedWhatsApp("app-secret", whatsappBody+" ")} {
		if _, err := a.Decode(headers, []byte(whatsappBody), time.Now()); !errors.Is(err, ErrUnauthorized) {
			t.Errorf("invalid signature: %v", err)
		}
	}
	for _, tc := range []struct {
		body string
		want error
	}{
		{whatsappBody + "!", ErrInvalid},
		{strings.Replace(whatsappBody, `"phone_number_id":"12345"`, `"phone_number_id":""`, 1), ErrUnauthorized},
		{strings.Replace(whatsappBody, `"from":"15550123"`, `"from":"invalid/target"`, 1), ErrInvalid},
		{strings.Replace(whatsappBody, "wamid.A", "", 1), ErrInvalid},
	} {
		if _, err := a.Decode(signedWhatsApp("app-secret", tc.body), []byte(tc.body), time.Now()); !errors.Is(err, tc.want) {
			t.Errorf("malformed payload: %v", err)
		}
	}
	fallback := testWhatsApp(t, "", "")
	got, err := fallback.Decode(signedWhatsApp("verify-token", whatsappBody), []byte(whatsappBody), time.Now())
	if err != nil || got.Message == nil || got.Message.ID != "wamid.A" || got.Message.Text != "One" ||
		got.Message.DisplayName != "Ada" || got.Message.Room != "15550123" || got.Message.ActorID != "15550123" ||
		!got.Message.Direct || !got.Message.Trigger || got.Message.Target.Room != "15550123" || got.Message.Target.Thread != "wamid.A" {
		t.Fatalf("single message: %+v, %v", got.Message, err)
	}
}

func TestWhatsAppDecodeMixedBatch(t *testing.T) {
	const body = `{"object":"whatsapp_business_account","entry":[
		{"changes":[
			{"field":"messages","value":{"metadata":{"phone_number_id":"555"},"messages":[{"type":"text","text":{"body":"foreign phone"}}]}},
			{"field":"messages","value":{"metadata":{"phone_number_id":"12345"},"statuses":[{"id":"wamid.sent","status":"sent"}]}},
			{"field":"smb_message_echoes","value":{"metadata":{"phone_number_id":"12345"},"message_echoes":[{"id":"wamid.echo","type":"text","text":{"body":"echo"}}]}},
			{"field":"messages","value":{"metadata":{"phone_number_id":"12345","display_phone_number":"+1 (800) 555-0100"},"messages":[
				{"from":"18005550100","id":"wamid.own","type":"text","text":{"body":"own text"}},
				{"type":"image","image":{"id":"image-id"}},
				{"from":"15550123","id":"wamid.A","type":"text","text":{"body":"first"}},
				{"from":"15550123","id":"wamid.B","type":"text","text":{"body":"second"}}
			]}}
		]},
		{"changes":[{"field":"messages","value":{"metadata":{"phone_number_id":"12345"},"messages":[
			{"from":"15550456","id":"wamid.C","type":"text","text":{"body":"third"}}
		]}}]}
	]}`
	a := testWhatsApp(t, "", "APP")
	got, err := a.Decode(signedWhatsApp("app-secret", body), []byte(body), time.Now())
	if err != nil || got.Message != nil || len(got.Messages) != 3 {
		t.Fatalf("batch = %+v, err = %v", got, err)
	}
	for i, id := range []string{"wamid.A", "wamid.B", "wamid.C"} {
		if m := got.Messages[i]; m.ID != id || m.DisplayName != m.Room {
			t.Errorf("message %d = %+v", i, m)
		}
	}
}

func TestWhatsAppCloudReply(t *testing.T) {
	received := make(chan string, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Product  string `json:"messaging_product"`
			To, Type string
			Text     struct{ Body string }
			Context  struct {
				MessageID string `json:"message_id"`
			}
		}
		if r.URL.Path != "/v21.0/12345/messages" || r.Method != http.MethodPost ||
			r.Header.Get("Authorization") != "Bearer access-token" || json.NewDecoder(r.Body).Decode(&req) != nil ||
			req.Product != "whatsapp" || req.To != "15550123" || req.Type != "text" || req.Context.MessageID != "wamid.A" {
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
		received <- req.Text.Body
		io.WriteString(w, `{"messages":[{"id":"wamid.sent"}]}`)
	}))
	defer server.Close()
	var parts []int
	ctx := WithReplyParts(t.Context(), func(part int, send func() error) error {
		parts = append(parts, part)
		return send()
	})
	target := Target{Room: "15550123", Thread: "wamid.A"}
	a := testWhatsApp(t, server.URL, "APP")
	first := strings.Repeat("界", 4096)
	if err := a.Reply(ctx, server.Client(), target, "event", first+"last"); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(parts, []int{0, 1}) || len(received) != 2 || <-received != first || <-received != "last" {
		t.Fatal("reply parts changed order, content, or size")
	}
	if err := a.Reply(ctx, server.Client(), Target{Room: "invalid/address"}, "event", "reply"); !errors.Is(err, ErrInvalid) {
		t.Fatalf("invalid target: %v", err)
	}
}

func TestWhatsAppReplyRejectsProviderFailure(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "access-token", http.StatusTooManyRequests)
	}))
	defer server.Close()
	a := testWhatsApp(t, server.URL, "APP")
	err := a.Reply(t.Context(), server.Client(), Target{Room: "15550123"}, "event", "reply")
	if !errors.Is(err, ErrDelivery) || strings.Contains(err.Error(), "access-token") {
		t.Fatalf("delivery failure: %v", err)
	}
}

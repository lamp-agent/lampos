package channels

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const feishuTestEvent = `{"schema":"2.0","header":{"event_type":"im.message.receive_v1","token":"test_verify","app_id":"cli_test"},"event":{"sender":{"sender_type":"user","sender_id":{"open_id":"ou_actor"}},"message":{"message_id":"om_msg","chat_id":"oc_chat","chat_type":"group","message_type":"text","content":"{\"text\":\"hello\"}","mentions":[{"id":{"open_id":"ou_bot"}}]}}}`

func feishuTestAdapter(t *testing.T, baseURL string, signed, staticToken bool) Adapter {
	t.Helper()
	config := Config{
		SecretEnv: "VERIFY", AppSecretEnv: "APP_SECRET", BaseURL: baseURL,
		BotID: "ou_bot", ProviderAppID: "cli_test",
	}
	if signed {
		config.EncryptKeyEnv = "ENCRYPT_KEY"
	}
	if staticToken {
		config.BotTokenEnv = "BOT_TOKEN"
	}
	env := map[string]string{"VERIFY": "test_verify", "ENCRYPT_KEY": "test_encrypt", "APP_SECRET": "secret_app", "BOT_TOKEN": "secret_bearer"}
	adapter, err := newFeishu(config, func(key string) string { return env[key] })
	if err != nil {
		t.Fatal(err)
	}
	return adapter
}

func TestFeishuTokenVerificationAndMapping(t *testing.T) {
	a := feishuTestAdapter(t, "", false, true)
	now := time.Now()
	challenge := []byte(`{"type":"url_verification","token":"test_verify","challenge":"expected"}`)
	result, err := a.Decode(nil, challenge, now)
	response, ok := result.Response.(map[string]string)
	if err != nil || !ok || response["challenge"] != "expected" || result.Message != nil {
		t.Fatalf("challenge response=%#v err=%v", result.Response, err)
	}
	if _, err := a.Decode(nil, bytes.Replace(challenge, []byte("test_verify"), []byte("wrong"), 1), now); !errors.Is(err, ErrUnauthorized) {
		t.Fatal("wrong challenge token accepted")
	}
	for _, tc := range []struct {
		name, body      string
		direct, trigger bool
	}{
		{"bot mentioned", feishuTestEvent, false, true},
		{"passive", strings.Replace(feishuTestEvent, "ou_bot", "ou_other", 1), false, false},
		{"direct", strings.Replace(strings.Replace(feishuTestEvent, "group", "p2p", 1), "ou_bot", "ou_other", 1), true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result, err := a.Decode(nil, []byte(tc.body), now)
			if err != nil || result.Message == nil {
				t.Fatalf("message rejected, err=%v", err)
			}
			m := result.Message
			if m.ID != "om_msg" || m.Room != "oc_chat" || m.Target.Room != "oc_chat" || m.ActorID != "ou_actor" || m.Direct != tc.direct || m.Trigger != tc.trigger || m.Text != "hello" {
				t.Fatalf("incorrect mapped message: %#v", m)
			}
		})
	}
	for _, body := range []string{
		strings.Replace(feishuTestEvent, `"sender_type":"user"`, `"sender_type":"app"`, 1),
		strings.Replace(feishuTestEvent, "ou_actor", "ou_bot", 1),
	} {
		if result, err := a.Decode(nil, []byte(body), now); err != nil || result.Message != nil {
			t.Fatalf("bot event entered ingress, err=%v", err)
		}
	}
	if _, err := a.Decode(nil, []byte(strings.Replace(feishuTestEvent, "cli_test", "cli_other", 1)), now); !errors.Is(err, ErrUnauthorized) {
		t.Fatal("cross-app event accepted")
	}
}

func feishuTestSign(body []byte, now time.Time) http.Header {
	stamp := strconv.FormatInt(now.Unix(), 10)
	signature := sha256.Sum256(append([]byte(stamp+"request_nonce"+"test_encrypt"), body...))
	return http.Header{
		"X-Lark-Request-Timestamp": {stamp},
		"X-Lark-Request-Nonce":     {"request_nonce"},
		"X-Lark-Signature":         {hex.EncodeToString(signature[:])},
	}
}

func feishuTestEncrypt(t *testing.T, body []byte) []byte {
	t.Helper()
	key := sha256.Sum256([]byte("test_encrypt"))
	block, err := aes.NewCipher(key[:])
	if err != nil {
		t.Fatal(err)
	}
	iv := bytes.Repeat([]byte{17}, aes.BlockSize)
	pad := aes.BlockSize - (len(body) % aes.BlockSize)
	data := append(append([]byte{}, body...), bytes.Repeat([]byte{byte(pad)}, pad)...)
	cipher.NewCBCEncrypter(block, iv).CryptBlocks(data, data)
	return []byte(fmt.Sprintf(`{"encrypt":%q}`, base64.StdEncoding.EncodeToString(append(iv, data...))))
}

func TestFeishuSignedEncryptedEvent(t *testing.T) {
	a := feishuTestAdapter(t, "", true, false)
	now := time.Now()
	encrypted := feishuTestEncrypt(t, []byte(feishuTestEvent))
	result, err := a.Decode(feishuTestSign(encrypted, now), encrypted, now)
	if err != nil || result.Message == nil || result.Message.Text != "hello" {
		t.Fatalf("signed encrypted event rejected, err=%v", err)
	}
	if _, err := a.Decode(nil, encrypted, now); !errors.Is(err, ErrUnauthorized) {
		t.Fatal("unsigned message accepted in signature mode")
	}
	if _, err := a.Decode(feishuTestSign(encrypted, now.Add(-6*time.Minute)), encrypted, now); !errors.Is(err, ErrUnauthorized) {
		t.Fatal("expired signature accepted")
	}
	if _, err := a.Decode(feishuTestSign(encrypted, now), append(encrypted, ' '), now); !errors.Is(err, ErrUnauthorized) {
		t.Fatal("modified event accepted")
	}
	wrongToken := feishuTestEncrypt(t, []byte(strings.Replace(feishuTestEvent, "test_verify", "wrong_token", 1)))
	if _, err := a.Decode(feishuTestSign(wrongToken, now), wrongToken, now); !errors.Is(err, ErrUnauthorized) {
		t.Fatal("signed event with an invalid verification token accepted")
	}
	challenge := feishuTestEncrypt(t, []byte(`{"type":"url_verification","token":"test_verify","challenge":"expected"}`))
	result, err = a.Decode(nil, challenge, now)
	response, ok := result.Response.(map[string]string)
	if err != nil || !ok || response["challenge"] != "expected" {
		t.Fatalf("encrypted challenge response=%#v err=%v", result.Response, err)
	}
	malformed := []byte(`{"encrypt":"short"}`)
	if _, err := a.Decode(feishuTestSign(malformed, now), malformed, now); !errors.Is(err, ErrUnauthorized) {
		t.Fatal("malformed ciphertext accepted")
	}
}

func TestFeishuReplyDeliveryCachesTokenAndKeepsStableRequestID(t *testing.T) {
	var grants atomic.Int64
	requests := make(chan map[string]string, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload map[string]string
		if r.Method != http.MethodPost || json.NewDecoder(r.Body).Decode(&payload) != nil {
			t.Error("invalid Feishu request")
		}
		switch r.URL.Path {
		case "/open-apis/auth/v3/tenant_access_token/internal":
			if payload["app_id"] != "cli_test" || payload["app_secret"] != "secret_app" {
				t.Error("wrong app credentials")
			}
			grants.Add(1)
			fmt.Fprint(w, `{"code":0,"tenant_access_token":"secret_bearer","expire":7200}`)
		case "/open-apis/im/v1/messages":
			if r.URL.Query().Get("receive_id_type") != "chat_id" || r.Header.Get("Authorization") != "Bearer secret_bearer" {
				t.Error("wrong Feishu destination or token")
			}
			requests <- payload
			fmt.Fprint(w, `{"code":0}`)
		default:
			t.Error("unexpected outbound request")
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer server.Close()
	a := feishuTestAdapter(t, server.URL, false, false)
	results := make(chan error, 2)
	for range 2 {
		go func() {
			results <- a.Reply(t.Context(), server.Client(), Target{Room: "oc_chat"}, "delivery", "hello")
		}()
	}
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	if grants.Load() != 1 || len(requests) != 2 {
		t.Fatal("token was not reused for two sends")
	}
	first, second := <-requests, <-requests
	if first["uuid"] == "" || first["uuid"] != second["uuid"] || first["msg_type"] != "text" || first["receive_id"] != "oc_chat" || first["content"] != `{"text":"hello"}` {
		t.Fatal("reply payload or stable request ID is incorrect")
	}
}

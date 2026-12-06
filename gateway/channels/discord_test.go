package channels

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf16"
)

func makeDiscordAdapter(t *testing.T, baseURL string) (Adapter, ed25519.PrivateKey) {
	t.Helper()
	key, signer, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	adapter, err := newDiscord(Config{BotID: "100", SecretEnv: "DISCORD_KEY", BaseURL: baseURL}, func(string) string {
		return hex.EncodeToString(key)
	})
	if err != nil {
		t.Fatal(err)
	}
	return adapter, signer
}

func discordHeaders(signer ed25519.PrivateKey, body []byte, now time.Time) http.Header {
	stamp := strconv.FormatInt(now.Unix(), 10)
	return http.Header{
		"X-Signature-Timestamp": {stamp},
		"X-Signature-Ed25519":   {hex.EncodeToString(ed25519.Sign(signer, append([]byte(stamp), body...)))},
	}
}

func TestDiscordAuthenticateAndMapInteractions(t *testing.T) {
	a, signer := makeDiscordAdapter(t, "")
	now := time.Now()
	ping := []byte(`{"type":1,"application_id":"100"}`)
	ingress, err := a.Decode(discordHeaders(signer, ping, now), ping, now)
	if err != nil || ingress.Message != nil || ingress.Response != (discordResponse{Type: 1}) {
		t.Fatalf("PING response=%#v err=%v", ingress.Response, err)
	}
	for _, tc := range []struct {
		name, body string
		offset     time.Duration
	}{
		{"modified body", `{"type":1,"application_id":"100","changed":true}`, 0},
		{"expired signature", string(ping), -6 * time.Minute},
		{"future signature", string(ping), 6 * time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := a.Decode(discordHeaders(signer, ping, now.Add(tc.offset)), []byte(tc.body), now); !errors.Is(err, ErrUnauthorized) {
				t.Fatalf("invalid signature accepted, err=%v", err)
			}
		})
	}
	wrongApp := []byte(`{"type":1,"application_id":"200"}`)
	if _, err := a.Decode(discordHeaders(signer, wrongApp, now), wrongApp, now); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("cross-app event accepted, err=%v", err)
	}
	for _, tc := range []struct {
		name, body, prompt string
		direct             bool
	}{
		{
			name: "DM slash", direct: true, prompt: "hello",
			body: `{"type":2,"application_id":"100","channel_id":"101","id":"102","user":{"id":"103","username":"user"},"token":"secret_token","data":{"type":1,"name":"ask","options":[{"value":"hello"}]}}`,
		},
		{
			name: "message context", prompt: "Ask lamp\nselected",
			body: `{"type":2,"application_id":"100","guild_id":"104","channel":{"id":"101"},"id":"102","member":{"user":{"id":"103","username":"user"}},"token":"secret_token","data":{"type":3,"name":"Ask lamp","target_id":"105","resolved":{"messages":{"105":{"content":"selected"}}}}}`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := []byte(tc.body)
			ingress, err := a.Decode(discordHeaders(signer, body, now), body, now)
			if err != nil || ingress.Message == nil || ingress.Response != (discordResponse{Type: 5}) {
				t.Fatalf("interaction not deferred, response=%#v err=%v", ingress.Response, err)
			}
			m := ingress.Message
			if m.ID != "102" || m.Room != "101" || m.ActorID != "103" || m.DisplayName != "user" || m.Text != tc.prompt || !m.Trigger || m.Direct != tc.direct || m.Target.Credential != "secret_token" {
				t.Fatal("interaction mapped incorrectly")
			}
			bot := []byte(strings.Replace(tc.body, `"username":"user"`, `"username":"user","bot":true`, 1))
			ignored, err := a.Decode(discordHeaders(signer, bot, now), bot, now)
			if err != nil || ignored.Message != nil {
				t.Fatalf("bot event entered ingress, err=%v", err)
			}
		})
	}
}

func TestDiscordFollowupDelivery(t *testing.T) {
	deliveries := make(chan string, 5)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/webhooks/100/interaction_token" || r.URL.Query().Get("wait") != "true" {
			t.Error("wrong Discord follow-up endpoint")
		}
		var request struct {
			Content         string `json:"content"`
			AllowedMentions struct {
				Parse []string `json:"parse"`
			} `json:"allowed_mentions"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Errorf("invalid reply JSON: %v", err)
		}
		if request.AllowedMentions.Parse == nil || len(request.AllowedMentions.Parse) != 0 || len(utf16.Encode([]rune(request.Content))) > 2000 {
			t.Error("reply did not suppress mentions or limit content length")
		}
		deliveries <- request.Content
		fmt.Fprint(w, `{}`)
	}))
	defer server.Close()
	a, _ := makeDiscordAdapter(t, server.URL)
	reply := strings.Repeat("🚀", 1000) + "@everyone"
	if err := a.Reply(t.Context(), server.Client(), Target{Credential: "interaction_token"}, "event", reply); err != nil {
		t.Fatal(err)
	}
	if len(deliveries) != 2 || <-deliveries+<-deliveries != reply {
		t.Fatal("Discord chunks did not preserve the reply")
	}
	if err := a.Reply(t.Context(), server.Client(), Target{Credential: "../../outside"}, "event", reply); !errors.Is(err, ErrInvalid) {
		t.Fatal("non-token path component accepted")
	}
}

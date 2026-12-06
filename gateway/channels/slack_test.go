package channels

import (
	"crypto/hmac"
	"crypto/sha256"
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
)

const (
	testSlackSecret = "test-signing-secret"
	testSlackToken  = "xoxb-test-token"
)

func testSlack(t *testing.T, baseURL string) Adapter {
	t.Helper()
	env := map[string]string{"SIGNING": testSlackSecret, "BOT": testSlackToken}
	a, err := newSlack(Config{
		BaseURL: baseURL, SecretEnv: "SIGNING", BotTokenEnv: "BOT", BotID: "UBOT", WorkspaceID: "TWS",
	}, func(name string) string { return env[name] })
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func slackTestHeaders(body string, signedAt time.Time) http.Header {
	timestamp := strconv.FormatInt(signedAt.Unix(), 10)
	mac := hmac.New(sha256.New, []byte(testSlackSecret))
	_, _ = fmt.Fprintf(mac, "v0:%s:%s", timestamp, body)
	h := http.Header{}
	h.Set("X-Slack-Signature", "v0="+hex.EncodeToString(mac.Sum(nil)))
	h.Set("X-Slack-Request-Timestamp", timestamp)
	return h
}

func TestSlackSignatureAndChallenge(t *testing.T) {
	a := testSlack(t, "")
	now := time.Unix(1700000000, 0)
	const challenge = `{"type":"url_verification", "challenge":"Slack challenge"}`
	for _, delta := range []time.Duration{-5 * time.Minute, 0, 5 * time.Minute} {
		result, err := a.Decode(slackTestHeaders(challenge, now.Add(delta)), []byte(challenge), now)
		if err != nil || result.PlainText != "Slack challenge" || result.Message != nil {
			t.Fatalf("signed challenge at %v returned %+v, %v", delta, result, err)
		}
	}
	for _, delta := range []time.Duration{-301 * time.Second, 301 * time.Second} {
		if _, err := a.Decode(slackTestHeaders(challenge, now.Add(delta)), []byte(challenge), now); !errors.Is(err, ErrUnauthorized) {
			t.Fatalf("replay outside window at %v: %v", delta, err)
		}
	}
	tampered := []byte(strings.ReplaceAll(challenge, "Slack", "Other"))
	if _, err := a.Decode(slackTestHeaders(challenge, now), tampered, now); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("modified body was accepted: %v", err)
	}
	if _, err := a.Decode(nil, []byte(challenge), now); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("unsigned challenge was accepted: %v", err)
	}
	wrongWorkspace := `{"type":"url_verification","team_id":"TOTHER","challenge":"other"}`
	if _, err := a.Decode(slackTestHeaders(wrongWorkspace, now), []byte(wrongWorkspace), now); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("challenge from another workspace was accepted: %v", err)
	}
}

func TestSlackMessageRoutingAndBotGuard(t *testing.T) {
	a := testSlack(t, "")
	now := time.Unix(1700000000, 0)
	for _, tc := range []struct {
		name, event, room, sessionThread, replyThread string
		direct, trigger, ignore                       bool
	}{
		{name: "direct", event: `{"type":"message","user":"U2","text":"Ask","channel":"D1","channel_type":"im","ts":"10.123456"}`, room: "D1", direct: true, trigger: true},
		{name: "group passive", event: `{"type":"message","user":"U2","text":"Notice","channel":"C1","ts":"10.123456"}`, room: "C1", replyThread: "10.123456"},
		{name: "group mention", event: `{"type":"app_mention","user":"U2","text":"<@UBOT> ask","channel":"C1","ts":"10.123456"}`, room: "C1", replyThread: "10.123456", trigger: true},
		{name: "existing thread", event: `{"type":"app_mention","user":"U2","text":"<@UBOT> ask","channel":"C1","ts":"10.123456","thread_ts":"9.123456"}`, room: "C1", sessionThread: "9.123456", replyThread: "9.123456", trigger: true},
		{name: "bot id", event: `{"type":"message","user":"U2","bot_id":"B1","text":"Ask","channel":"D1","ts":"10.123456"}`, ignore: true},
		{name: "own bot user", event: `{"type":"message","user":"UBOT","text":"Ask","channel":"D1","ts":"10.123456"}`, ignore: true},
		{name: "edit", event: `{"type":"message","subtype":"message_changed","user":"U2","text":"Edited","channel":"D1","ts":"10.123456"}`, ignore: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := `{"type":"event_callback","team_id":"TWS","event_id":"EvSame","event":` + tc.event + `}`
			result, err := a.Decode(slackTestHeaders(body, now), []byte(body), now)
			if err != nil {
				t.Fatal(err)
			}
			m := result.Message
			if tc.ignore {
				if m != nil {
					t.Fatalf("ignored event produced a message: %+v", m)
				}
				return
			}
			if m == nil || m.ID != "EvSame" || m.Room != tc.room || m.Target.Room != tc.room || m.ActorID != "U2" || m.Thread != tc.sessionThread || m.Target.Thread != tc.replyThread || m.Direct != tc.direct || m.Trigger != tc.trigger {
				t.Fatalf("unexpected message: %+v", m)
			}
			again, err := a.Decode(slackTestHeaders(body, now), []byte(body), now)
			if err != nil || again.Message == nil || *again.Message != *m {
				t.Fatal("retry changed the message identity or routing")
			}
		})
	}
	for _, body := range []string{`{"type":"event_callback"}`, `{"type":"event_callback","team_id":"TOTHER"}`} {
		if _, err := a.Decode(slackTestHeaders(body, now), []byte(body), now); !errors.Is(err, ErrUnauthorized) {
			t.Fatalf("unbound workspace was accepted: %v", err)
		}
	}
}

func TestSlackReplyUsesThreadAndRejectsProviderErrors(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Channel     string `json:"channel"`
			ThreadTS    string `json:"thread_ts"`
			Text        string `json:"text"`
			Parse       string `json:"parse"`
			Markdown    bool   `json:"mrkdwn"`
			UnfurlLinks bool   `json:"unfurl_links"`
			UnfurlMedia bool   `json:"unfurl_media"`
		}
		if r.Method != http.MethodPost || r.URL.Path != "/api/chat.postMessage" || r.Header.Get("Authorization") != "Bearer "+testSlackToken ||
			json.NewDecoder(r.Body).Decode(&body) != nil || body.Channel != "C1" || body.ThreadTS != "9.123456" || body.Parse != "none" || body.Markdown || body.UnfurlLinks || body.UnfurlMedia {
			http.Error(w, "unexpected request", http.StatusBadRequest)
			return
		}
		if body.Text == "reject" {
			_, _ = w.Write([]byte(`{"ok":false,"error":"` + testSlackToken + `"}`))
			return
		}
		if body.Text != "Hello &amp; &lt;@U2&gt;" {
			http.Error(w, "unexpected reply text", http.StatusBadRequest)
			return
		}
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer server.Close()
	a := testSlack(t, server.URL+"/api")
	target := Target{Room: "C1", Thread: "9.123456"}
	if err := a.Reply(t.Context(), server.Client(), target, "event", "Hello & <@U2>"); err != nil {
		t.Fatal(err)
	}
	if err := a.Reply(t.Context(), server.Client(), target, "event", "reject"); err == nil || strings.Contains(err.Error(), testSlackToken) {
		t.Fatal("provider failure was missing or exposed the bot credential")
	}
}
